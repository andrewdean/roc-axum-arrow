import pf.Query

# Pure Roc domain model for the 10-million-row `trades-10m.csv` dataset.
# Zero Rust code references trades, symbols, sides, or venues.

Trade :: {}.{
    Symbol : [AllSymbols, Brk, Tsla, Amzn, Msft, Nvda, Aapl]

    Side : [AllSides, Buy, Sell]

    Venue : [AllVenues, Nyse, Nasdaq, Iex, Bats]

    RowLimit : [Limit500, Limit5k, Limit50k, Limit250k, Unlimited]

    ChunkSize : [Chunk512, Chunk4k, Chunk16k, Chunk64k]

    State : {
        symbol : Symbol,
        side : Side,
        venue : Venue,
        row_limit : RowLimit,
        chunk_size : ChunkSize,
        live_tape : Bool,
    }

    source_file : Str
    source_file = "trades-10m.csv"

    row_id_col : Str
    row_id_col = "trade_id"

    col_config_json : Str
    col_config_json = "{\"trade_id\":{\"format\":\"id\",\"maxWidth\":135},\"symbol\":{\"maxWidth\":110},\"side\":{\"maxWidth\":100},\"venue\":{\"maxWidth\":120},\"price\":{\"format\":\"usd\",\"maxWidth\":135},\"quantity\":{\"format\":\"int\",\"maxWidth\":135}}"

    default_state : State
    default_state = {
        symbol: AllSymbols,
        side: AllSides,
        venue: AllVenues,
        row_limit: Limit5k,
        chunk_size: Chunk4k,
        live_tape: False,
    }

    # Empty default_sort preserves natural trade_id order so DataCatalog uses its
    # zero-copy / streaming-filter path across all 10M rows with minimal TTFB.
    default_sort : List(Query.SortSpec)
    default_sort = []

    parse_symbol : Str -> Try(Symbol, [UnknownFilter(Str)])
    parse_symbol = |raw| match raw.trim() {
        "all" => Ok(AllSymbols)
        "BRK" => Ok(Brk)
        "TSLA" => Ok(Tsla)
        "AMZN" => Ok(Amzn)
        "MSFT" => Ok(Msft)
        "NVDA" => Ok(Nvda)
        "AAPL" => Ok(Aapl)
        other => Err(UnknownFilter(other))
    }

    symbol_to_str : Symbol -> Str
    symbol_to_str = |s| match s {
        AllSymbols => "all"
        Brk => "BRK"
        Tsla => "TSLA"
        Amzn => "AMZN"
        Msft => "MSFT"
        Nvda => "NVDA"
        Aapl => "AAPL"
    }

    symbol_label : Symbol -> Str
    symbol_label = |s| match s {
        AllSymbols => "All Symbols"
        Brk => "BRK (10k)"
        Tsla => "TSLA (90k)"
        Amzn => "AMZN (900k)"
        Msft => "MSFT (2M)"
        Nvda => "NVDA (3M)"
        Aapl => "AAPL (4M)"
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

    side_label : Side -> Str
    side_label = |s| match s {
        AllSides => "All Sides"
        Buy => "BUY"
        Sell => "SELL"
    }

    parse_venue : Str -> Try(Venue, [UnknownFilter(Str)])
    parse_venue = |raw| match raw.trim() {
        "all" => Ok(AllVenues)
        "NYSE" => Ok(Nyse)
        "NASDAQ" => Ok(Nasdaq)
        "IEX" => Ok(Iex)
        "BATS" => Ok(Bats)
        other => Err(UnknownFilter(other))
    }

    venue_to_str : Venue -> Str
    venue_to_str = |v| match v {
        AllVenues => "all"
        Nyse => "NYSE"
        Nasdaq => "NASDAQ"
        Iex => "IEX"
        Bats => "BATS"
    }

    venue_label : Venue -> Str
    venue_label = |v| match v {
        AllVenues => "All Venues"
        Nyse => "NYSE"
        Nasdaq => "NASDAQ"
        Iex => "IEX"
        Bats => "BATS"
    }

    parse_row_limit : Str -> Try(RowLimit, [UnknownFilter(Str)])
    parse_row_limit = |raw| match raw.trim() {
        "500" => Ok(Limit500)
        "5000" => Ok(Limit5k)
        "50000" => Ok(Limit50k)
        "250000" => Ok(Limit250k)
        "all" => Ok(Unlimited)
        other => Err(UnknownFilter(other))
    }

    row_limit_to_str : RowLimit -> Str
    row_limit_to_str = |l| match l {
        Limit500 => "500"
        Limit5k => "5000"
        Limit50k => "50000"
        Limit250k => "250000"
        Unlimited => "all"
    }

    row_limit_to_u64 : RowLimit -> U64
    row_limit_to_u64 = |l| match l {
        Limit500 => 500
        Limit5k => 5000
        Limit50k => 50000
        Limit250k => 250000
        Unlimited => 0
    }

    row_limit_label : RowLimit -> Str
    row_limit_label = |l| match l {
        Limit500 => "500"
        Limit5k => "5k"
        Limit50k => "50k"
        Limit250k => "250k"
        Unlimited => "All (10M)"
    }

    parse_chunk_size : Str -> Try(ChunkSize, [UnknownFilter(Str)])
    parse_chunk_size = |raw| match raw.trim() {
        "512" => Ok(Chunk512)
        "4096" => Ok(Chunk4k)
        "16384" => Ok(Chunk16k)
        "65536" => Ok(Chunk64k)
        other => Err(UnknownFilter(other))
    }

    chunk_size_to_str : ChunkSize -> Str
    chunk_size_to_str = |c| match c {
        Chunk512 => "512"
        Chunk4k => "4096"
        Chunk16k => "16384"
        Chunk64k => "65536"
    }

    chunk_size_to_u64 : ChunkSize -> U64
    chunk_size_to_u64 = |c| match c {
        Chunk512 => 512
        Chunk4k => 4096
        Chunk16k => 16384
        Chunk64k => 65536
    }

    chunk_size_label : ChunkSize -> Str
    chunk_size_label = |c| match c {
        Chunk512 => "512"
        Chunk4k => "4k"
        Chunk16k => "16k"
        Chunk64k => "64k"
    }

    to_predicates : State -> List(Query.Predicate)
    to_predicates = |st| {
        sym_preds = match st.symbol {
            AllSymbols => []
            Brk => [Query.eq("symbol", "BRK")]
            Tsla => [Query.eq("symbol", "TSLA")]
            Amzn => [Query.eq("symbol", "AMZN")]
            Msft => [Query.eq("symbol", "MSFT")]
            Nvda => [Query.eq("symbol", "NVDA")]
            Aapl => [Query.eq("symbol", "AAPL")]
        }
        side_preds = match st.side {
            AllSides => []
            Buy => [Query.eq("side", "BUY")]
            Sell => [Query.eq("side", "SELL")]
        }
        venue_preds = match st.venue {
            AllVenues => []
            Nyse => [Query.eq("venue", "NYSE")]
            Nasdaq => [Query.eq("venue", "NASDAQ")]
            Iex => [Query.eq("venue", "IEX")]
            Bats => [Query.eq("venue", "BATS")]
        }
        sym_preds.concat(side_preds).concat(venue_preds)
    }

    parse_live_tape : Str -> Try(Bool, [UnknownFilter(Str)])
    parse_live_tape = |raw| match raw.trim() {
        "on" => Ok(True)
        "true" => Ok(True)
        "off" => Ok(False)
        "false" => Ok(False)
        other => Err(UnknownFilter(other))
    }

    summary : State -> Str
    summary = |st| {
        live_tag = if st.live_tape { " · LIVE" } else { "" }
        "${symbol_label(st.symbol)} · ${side_label(st.side)} · ${venue_label(st.venue)} · Limit ${row_limit_label(st.row_limit)} · Chunk ${chunk_size_label(st.chunk_size)}${live_tag}"
    }

    chart_spec : State -> { title : Str, group_by : Str, value_col : Str, value_label : Str, filter_key : Str, active_value : Str }
    chart_spec = |st| {
        active = match st.symbol {
            AllSymbols => ""
            Brk => "BRK"
            Tsla => "TSLA"
            Amzn => "AMZN"
            Msft => "MSFT"
            Nvda => "NVDA"
            Aapl => "AAPL"
        }
        {
            title: "Trades by Symbol",
            group_by: "symbol",
            value_col: "quantity",
            value_label: "Share Volume",
            filter_key: "symbol",
            active_value: active,
        }
    }

    kpi_spec : { price_col : Str, value_col : Str, value_label : Str, price_label : Str }
    kpi_spec = {
        price_col: "price",
        value_col: "quantity",
        value_label: "Share Volume",
        price_label: "Price",
    }
}

expect Trade.parse_symbol("BRK") == Ok(Brk)
expect Trade.parse_symbol("GOOG") == Err(UnknownFilter("GOOG"))
expect Trade.parse_side("BUY") == Ok(Buy)
expect Trade.parse_venue("IEX") == Ok(Iex)
expect Trade.parse_row_limit("50000") == Ok(Limit50k)
expect Trade.parse_chunk_size("16384") == Ok(Chunk16k)
expect Trade.to_predicates({ symbol: Brk, side: Buy, venue: Iex, row_limit: Limit5k, chunk_size: Chunk4k, live_tape: False }).len() == 3
expect Trade.parse_live_tape("on") == Ok(True)
expect Trade.parse_live_tape("off") == Ok(False)
expect Trade.to_predicates(Trade.default_state).len() == 0
