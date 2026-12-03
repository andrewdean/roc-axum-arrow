import pf.Query

# Pure Roc domain model for the multi-table DataFusion SQL Join view:
# `trades-10m` (Parquet/CSV) INNER JOIN `venues-000.csv` ON venue = venue.
# Zero dataset-specific join code exists in Rust!

VenueAnalytics :: {}.{
    Region : [AllRegions, UsEast, UsMidwest]

    Side : [AllSides, Buy, Sell]

    RowLimit : [Limit5k, Limit50k, Limit250k, Unlimited]

    State : {
        region : Region,
        side : Side,
        row_limit : RowLimit,
    }

    source_file : Str
    source_file = "trades-10m.csv"

    join_spec : Query.JoinSpec
    join_spec = Query.inner_join("venues-000.csv", "venue", "venue")

    row_id_col : Str
    row_id_col = "trade_id"

    col_config_json : Str
    col_config_json = "{\"trade_id\":{\"format\":\"id\",\"maxWidth\":125},\"symbol\":{\"maxWidth\":95},\"side\":{\"maxWidth\":85},\"venue\":{\"maxWidth\":95},\"venue_name\":{\"header\":\"Exchange Name\",\"minWidth\":185},\"region\":{\"maxWidth\":115},\"mic_code\":{\"header\":\"MIC\",\"mono\":true,\"maxWidth\":90},\"fee_bps\":{\"header\":\"Fee (bps)\",\"format\":\"dec\",\"maxWidth\":105},\"lit_market\":{\"header\":\"Lit\",\"format\":\"bool\",\"maxWidth\":80},\"price\":{\"format\":\"usd\",\"maxWidth\":115},\"quantity\":{\"format\":\"int\",\"maxWidth\":110}}"

    default_state : State
    default_state = {
        region: AllRegions,
        side: AllSides,
        row_limit: Limit5k,
    }

    default_sort : List(Query.SortSpec)
    default_sort = []

    parse_region : Str -> Try(Region, [UnknownFilter(Str)])
    parse_region = |raw| match raw.trim() {
        "all" => Ok(AllRegions)
        "US-East" => Ok(UsEast)
        "US-Midwest" => Ok(UsMidwest)
        other => Err(UnknownFilter(other))
    }

    region_to_str : Region -> Str
    region_to_str = |r| match r {
        AllRegions => "all"
        UsEast => "US-East"
        UsMidwest => "US-Midwest"
    }

    region_label : Region -> Str
    region_label = |r| match r {
        AllRegions => "All Regions"
        UsEast => "US-East (NYSE/NASDAQ)"
        UsMidwest => "US-Midwest (IEX/BATS)"
    }

    parse_side : Str -> Try(Side, [UnknownFilter(Str)])
    parse_side = |raw| match raw.trim() {
        "all" => Ok(AllSides)
        "BUY" => Ok(Buy)
        "SELL" => Ok(Sell)
        other => Err(UnknownFilter(other))
    }

    side_to_str : Side -> Str
    side_to_str = |s| match s {
        AllSides => "all"
        Buy => "BUY"
        Sell => "SELL"
    }

    parse_row_limit : Str -> Try(RowLimit, [UnknownFilter(Str)])
    parse_row_limit = |raw| match raw.trim() {
        "5000" => Ok(Limit5k)
        "50000" => Ok(Limit50k)
        "250000" => Ok(Limit250k)
        "all" => Ok(Unlimited)
        other => Err(UnknownFilter(other))
    }

    row_limit_to_str : RowLimit -> Str
    row_limit_to_str = |l| match l {
        Limit5k => "5000"
        Limit50k => "50000"
        Limit250k => "250000"
        Unlimited => "all"
    }

    row_limit_to_u64 : RowLimit -> U64
    row_limit_to_u64 = |l| match l {
        Limit5k => 5000
        Limit50k => 50000
        Limit250k => 250000
        Unlimited => 0
    }

    to_predicates : State -> List(Query.Predicate)
    to_predicates = |st| {
        reg_preds = match st.region {
            AllRegions => []
            UsEast => [Query.eq("region", "US-East")]
            UsMidwest => [Query.eq("region", "US-Midwest")]
        }
        side_preds = match st.side {
            AllSides => []
            Buy => [Query.eq("side", "BUY")]
            Sell => [Query.eq("side", "SELL")]
        }
        reg_preds.concat(side_preds)
    }

    summary : State -> Str
    summary = |st| "trades ⋈ venues · ${region_label(st.region)} · ${side_to_str(st.side)} · Limit ${row_limit_to_str(st.row_limit)}"

    chart_spec : State -> { title : Str, group_by : Str, value_col : Str, value_label : Str, filter_key : Str, active_value : Str }
    chart_spec = |st| {
        active = match st.region {
            AllRegions => ""
            UsEast => "US-East"
            UsMidwest => "US-Midwest"
        }
        {
            title: "Joined Volume by Region (trades ⋈ venues)",
            group_by: "region",
            value_col: "quantity",
            value_label: "Share Volume",
            filter_key: "region",
            active_value: active,
        }
    }

    kpi_spec : { price_col : Str, value_col : Str, value_label : Str, price_label : Str }
    kpi_spec = {
        price_col: "price",
        value_col: "quantity",
        value_label: "Joined Volume",
        price_label: "Price",
    }
}

expect VenueAnalytics.parse_region("US-Midwest") == Ok(UsMidwest)
expect VenueAnalytics.parse_region("APAC") == Err(UnknownFilter("APAC"))
expect VenueAnalytics.to_predicates({ region: UsEast, side: Buy, row_limit: Limit5k }).len() == 2
