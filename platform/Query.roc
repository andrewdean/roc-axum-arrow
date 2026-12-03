import WireJson

# Generic declarative query IR compiled by Roc apps and executed by the Rust Arrow DataCatalog.
Query :: {}.{
    Op : [
        Eq,
        Ne,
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

    eq : Str, Str -> Predicate
    eq = |col, val| { col, op: Eq, val }

    ne : Str, Str -> Predicate
    ne = |col, val| { col, op: Ne, val }

    is_null : Str -> Predicate
    is_null = |col| { col, op: IsNull, val: "" }

    is_not_null : Str -> Predicate
    is_not_null = |col| { col, op: IsNotNull, val: "" }

    asc : Str -> SortSpec
    asc = |col| { col, dir: Asc }

    desc : Str -> SortSpec
    desc = |col| { col, dir: Desc }

    op_to_str : Op -> Str
    op_to_str = |op| match op {
        Eq => "eq"
        Ne => "ne"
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

    encode_filter : List(Predicate), List(SortSpec), Str -> Str
    encode_filter = |predicates, default_sort, grid_query_raw|
        encode_filter_with_opts(predicates, default_sort, grid_query_raw, 0, 0)

    encode_filter_with_opts : List(Predicate), List(SortSpec), Str, U64, U64 -> Str
    encode_filter_with_opts = |predicates, default_sort, grid_query_raw, limit, batch_size| {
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
        "{\"predicates\":[${preds_json}],\"defaultSort\":[${sort_json}],\"gridQuery\":${gq}${limit_field}${batch_field}}"
    }
}

expect Query.encode_predicate(Query.eq("currency_code", "EUR")) == "{\"col\":\"currency_code\",\"op\":\"eq\",\"val\":\"EUR\"}"
expect Query.encode_predicate(Query.is_null("closed_on")) == "{\"col\":\"closed_on\",\"op\":\"is_null\",\"val\":\"\"}"
expect Query.encode_filter([Query.eq("account_type", "CASH")], [Query.desc("opened_on")], "") == "{\"predicates\":[{\"col\":\"account_type\",\"op\":\"eq\",\"val\":\"CASH\"}],\"defaultSort\":[{\"col\":\"opened_on\",\"dir\":\"desc\"}],\"gridQuery\":{}}"
expect Query.encode_filter_with_opts([], [], "", 5000, 4096) == "{\"predicates\":[],\"defaultSort\":[],\"gridQuery\":{},\"limit\":5000,\"batchSize\":4096}"
