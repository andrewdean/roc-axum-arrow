import pf.Query

# Pure Roc domain model for `account-000.csv`.
# Added without modifying or recompiling a single line of Rust!

Account :: {}.{
    AccountType : [AllTypes, Custody, Cash]

    Currency : [AllCurrencies, Usd, Eur, Gbp, Jpy]

    AccountStatus : [AllStatuses, OpenOnly, ClosedOnly]

    State : {
        account_type : AccountType,
        currency : Currency,
        status : AccountStatus,
    }

    source_file : Str
    source_file = "account-000.csv"

    row_id_col : Str
    row_id_col = "account_id"

    col_config_json : Str
    col_config_json = "{\"account_id\":{\"format\":\"id\",\"maxWidth\":125},\"fund_id\":{\"format\":\"id\",\"maxWidth\":100},\"custodian_lei\":{\"header\":\"Custodian LEI\",\"mono\":true,\"minWidth\":210},\"account_type\":{\"maxWidth\":130},\"currency_code\":{\"header\":\"Currency\",\"maxWidth\":110},\"opened_on\":{\"format\":\"date\",\"maxWidth\":130},\"closed_on\":{\"format\":\"date\",\"maxWidth\":125},\"external_account_number\":{\"header\":\"External Account\",\"mono\":true,\"minWidth\":175}}"

    default_state : State
    default_state = {
        account_type: AllTypes,
        currency: AllCurrencies,
        status: AllStatuses,
    }

    default_sort : List(Query.SortSpec)
    default_sort = [Query.asc("account_id")]

    parse_account_type : Str -> Try(AccountType, [UnknownFilter(Str)])
    parse_account_type = |raw| match raw.trim() {
        "all" => Ok(AllTypes)
        "custody" => Ok(Custody)
        "cash" => Ok(Cash)
        other => Err(UnknownFilter(other))
    }

    account_type_to_str : AccountType -> Str
    account_type_to_str = |t| match t {
        AllTypes => "all"
        Custody => "custody"
        Cash => "cash"
    }

    account_type_label : AccountType -> Str
    account_type_label = |t| match t {
        AllTypes => "All Types"
        Custody => "Custody"
        Cash => "Cash"
    }

    parse_currency : Str -> Try(Currency, [UnknownFilter(Str)])
    parse_currency = |raw| match raw.trim() {
        "all" => Ok(AllCurrencies)
        "USD" => Ok(Usd)
        "EUR" => Ok(Eur)
        "GBP" => Ok(Gbp)
        "JPY" => Ok(Jpy)
        other => Err(UnknownFilter(other))
    }

    currency_to_str : Currency -> Str
    currency_to_str = |c| match c {
        AllCurrencies => "all"
        Usd => "USD"
        Eur => "EUR"
        Gbp => "GBP"
        Jpy => "JPY"
    }

    currency_label : Currency -> Str
    currency_label = |c| match c {
        AllCurrencies => "All CCY"
        Usd => "USD"
        Eur => "EUR"
        Gbp => "GBP"
        Jpy => "JPY"
    }

    parse_status : Str -> Try(AccountStatus, [UnknownFilter(Str)])
    parse_status = |raw| match raw.trim() {
        "all" => Ok(AllStatuses)
        "open" => Ok(OpenOnly)
        "closed" => Ok(ClosedOnly)
        other => Err(UnknownFilter(other))
    }

    status_to_str : AccountStatus -> Str
    status_to_str = |s| match s {
        AllStatuses => "all"
        OpenOnly => "open"
        ClosedOnly => "closed"
    }

    status_label : AccountStatus -> Str
    status_label = |s| match s {
        AllStatuses => "All Statuses"
        OpenOnly => "Open Only"
        ClosedOnly => "Closed Only"
    }

    to_predicates : State -> List(Query.Predicate)
    to_predicates = |st| {
        type_preds = match st.account_type {
            AllTypes => []
            Custody => [Query.eq("account_type", "CUSTODY")]
            Cash => [Query.eq("account_type", "CASH")]
        }
        ccy_preds = match st.currency {
            AllCurrencies => []
            Usd => [Query.eq("currency_code", "USD")]
            Eur => [Query.eq("currency_code", "EUR")]
            Gbp => [Query.eq("currency_code", "GBP")]
            Jpy => [Query.eq("currency_code", "JPY")]
        }
        status_preds = match st.status {
            AllStatuses => []
            OpenOnly => [Query.is_null("closed_on")]
            ClosedOnly => [Query.is_not_null("closed_on")]
        }
        type_preds.concat(ccy_preds).concat(status_preds)
    }

    summary : State -> Str
    summary = |st| "${account_type_label(st.account_type)} · ${currency_label(st.currency)} · ${status_label(st.status)}"

    chart_spec : State -> { title : Str, group_by : Str, value_col : Str, value_label : Str, filter_key : Str, active_value : Str }
    chart_spec = |st| {
        active = match st.currency {
            AllCurrencies => ""
            Usd => "USD"
            Eur => "EUR"
            Gbp => "GBP"
            Jpy => "JPY"
        }
        {
            title: "Accounts by Currency",
            group_by: "currency_code",
            value_col: "",
            value_label: "Accounts",
            filter_key: "currency",
            active_value: active,
        }
    }

    kpi_spec : { price_col : Str, value_col : Str, value_label : Str, price_label : Str }
    kpi_spec = {
        price_col: "",
        value_col: "",
        value_label: "",
        price_label: "",
    }
}

expect Account.parse_account_type("custody") == Ok(Custody)
expect Account.parse_currency("EUR") == Ok(Eur)
expect Account.parse_status("open") == Ok(OpenOnly)
expect Account.parse_currency("CHF") == Err(UnknownFilter("CHF"))
expect Account.to_predicates({ account_type: Cash, currency: Eur, status: OpenOnly }).len() == 3
expect Account.to_predicates(Account.default_state).len() == 0
