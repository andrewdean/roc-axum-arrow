import WireJson

# Generic declarative query IR compiled by Roc apps and executed by the Rust Arrow DataCatalog,
# Apache DataFusion 46 engine, or an external Apache Arrow Flight gRPC server.
Query :: {}.{
    Op : [
        Eq,
        Ne,
        InList,
        Lt,
        Lte,
        Gt,
        Gte,
        Contains,
        NotContains,
        StartsWith,
        EndsWith,
        IsNull,
        IsNotNull,
    ]

    Predicate : {
        col : Str,
        op : Op,
        val : Str,
    }

    SortDir : [Asc, Desc]

    SortSpec : {
        col : Str,
        dir : SortDir,
    }

    JoinSpec : {
        right_dataset : Str,
        left_key : Str,
        right_key : Str,
        join_type : Str,
    }

    eq : Str, Str -> Predicate
    eq = |col, val| { col, op: Eq, val }

    ne : Str, Str -> Predicate
    ne = |col, val| { col, op: Ne, val }

    in_list : Str, List(Str) -> Predicate
    in_list = |col, vals| { col, op: InList, val: Str.join_with(vals, ",") }

    is_null : Str -> Predicate
    is_null = |col| { col, op: IsNull, val: "" }

    is_not_null : Str -> Predicate
    is_not_null = |col| { col, op: IsNotNull, val: "" }

    asc : Str -> SortSpec
    asc = |col| { col, dir: Asc }

    desc : Str -> SortSpec
    desc = |col| { col, dir: Desc }

    inner_join : Str, Str, Str -> JoinSpec
    inner_join = |right_dataset, left_key, right_key| {
        right_dataset,
        left_key,
        right_key,
        join_type: "inner",
    }

    op_to_str : Op -> Str
    op_to_str = |op| match op {
        Eq => "eq"
        Ne => "ne"
        InList => "in"
        Lt => "lt"
        Lte => "lte"
        Gt => "gt"
        Gte => "gte"
        Contains => "contains"
        NotContains => "not_contains"
        StartsWith => "starts_with"
        EndsWith => "ends_with"
        IsNull => "is_null"
        IsNotNull => "is_not_null"
    }

    dir_to_str : SortDir -> Str
    dir_to_str = |dir| match dir {
        Asc => "asc"
        Desc => "desc"
    }

    encode_predicate : Predicate -> Str
    encode_predicate = |{ col, op, val }|
        "{\"col\":${WireJson.encode_str(col)},\"op\":${WireJson.encode_str(op_to_str(op))},\"val\":${WireJson.encode_str(val)}}"

    encode_sort : SortSpec -> Str
    encode_sort = |{ col, dir }|
        "{\"col\":${WireJson.encode_str(col)},\"dir\":${WireJson.encode_str(dir_to_str(dir))}}"

    encode_join : JoinSpec -> Str
    encode_join = |{ right_dataset, left_key, right_key, join_type }|
        "{\"rightDataset\":${WireJson.encode_str(right_dataset)},\"leftKey\":${WireJson.encode_str(left_key)},\"rightKey\":${WireJson.encode_str(right_key)},\"joinType\":${WireJson.encode_str(join_type)}}"

    encode_filter : List(Predicate), List(SortSpec), Str -> Str
    encode_filter = |predicates, default_sort, grid_query_raw|
        encode_filter_with_opts(predicates, default_sort, grid_query_raw, 0, 0)

    encode_filter_with_opts : List(Predicate), List(SortSpec), Str, U64, U64 -> Str
    encode_filter_with_opts = |predicates, default_sort, grid_query_raw, limit, batch_size|
        encode_filter_internal(predicates, default_sort, grid_query_raw, limit, batch_size, "")

    encode_filter_with_join : List(Predicate), List(SortSpec), Str, U64, JoinSpec -> Str
    encode_filter_with_join = |predicates, default_sort, grid_query_raw, limit, join_spec|
        encode_filter_internal(
            predicates,
            default_sort,
            grid_query_raw,
            limit,
            0,
            ",\"join\":${encode_join(join_spec)}",
        )

    encode_filter_internal : List(Predicate), List(SortSpec), Str, U64, U64, Str -> Str
    encode_filter_internal = |predicates, default_sort, grid_query_raw, limit, batch_size, join_field| {
        preds_json = Str.join_with(predicates.map(encode_predicate), ",")
        sort_json = Str.join_with(default_sort.map(encode_sort), ",")
        gq =
            if grid_query_raw.trim().is_empty() {
                "{}"
            } else {
                grid_query_raw
            }
        limit_field =
            if limit > 0 {
                ",\"limit\":${limit.to_str()}"
            } else {
                ""
            }
        batch_field =
            if batch_size > 0 {
                ",\"batchSize\":${batch_size.to_str()}"
            } else {
                ""
            }
        "{\"predicates\":[${preds_json}],\"defaultSort\":[${sort_json}],\"gridQuery\":${gq}${limit_field}${batch_field}${join_field}}"
    }
}

expect Query.encode_predicate(Query.eq("currency_code", "EUR")) == "{\"col\":\"currency_code\",\"op\":\"eq\",\"val\":\"EUR\"}"
expect Query.encode_predicate(Query.in_list("currency_code", ["EUR", "GBP"])) == "{\"col\":\"currency_code\",\"op\":\"in\",\"val\":\"EUR,GBP\"}"
expect Query.encode_predicate(Query.is_null("closed_on")) == "{\"col\":\"closed_on\",\"op\":\"is_null\",\"val\":\"\"}"
expect Query.encode_filter([Query.eq("account_type", "CASH")], [Query.desc("opened_on")], "") == "{\"predicates\":[{\"col\":\"account_type\",\"op\":\"eq\",\"val\":\"CASH\"}],\"defaultSort\":[{\"col\":\"opened_on\",\"dir\":\"desc\"}],\"gridQuery\":{}}"
expect Query.encode_filter_with_opts([], [], "", 5000, 4096) == "{\"predicates\":[],\"defaultSort\":[],\"gridQuery\":{},\"limit\":5000,\"batchSize\":4096}"
expect Query.encode_filter_with_join([], [], "", 5000, Query.inner_join("venues-000.csv", "venue", "venue")).contains("\"rightDataset\":\"venues-000.csv\"")
