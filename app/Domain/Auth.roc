import pf.Query

# Pure Roc RBAC & Row-Level Security (RLS) policy engine.
# Mandatory RLS predicates are compiled into EVERY HMAC-signed FlightTicket by Roc before
# the Rust host signs it — making RLS completely un-bypassable across <arrow-grid>,
# <arrow-chart>, <arrow-kpi>, Clear Filters, and /export (CSV/Parquet).

Auth :: {}.{
    Role : [
        Admin,
        EmeaDesk,
        IexTrader,
    ]

    parse_role : Str -> Try(Role, [UnknownRole(Str)])
    parse_role = |raw| match raw.trim() {
        "" => Ok(Admin)
        "admin" | "Admin" | "ADMIN" => Ok(Admin)
        "emea" | "EMEA" | "emea_desk" | "EMEA_DESK" => Ok(EmeaDesk)
        "iex" | "IEX" | "iex_trader" | "IEX_TRADER" => Ok(IexTrader)
        other => Err(UnknownRole(other))
    }

    role_to_str : Role -> Str
    role_to_str = |r| match r {
        Admin => "admin"
        EmeaDesk => "emea_desk"
        IexTrader => "iex_trader"
    }

    role_label : Role -> Str
    role_label = |r| match r {
        Admin => "Admin (All Data)"
        EmeaDesk => "EMEA Desk (RLS)"
        IexTrader => "IEX Trader (RLS)"
    }

    equities_rls : Role -> List(Query.Predicate)
    equities_rls = |role| match role {
        Admin => []
        EmeaDesk => [Query.eq("voting_rights", "true")]
        IexTrader => []
    }

    accounts_rls : Role -> List(Query.Predicate)
    accounts_rls = |role| match role {
        Admin => []
        EmeaDesk => [Query.in_list("currency_code", ["EUR", "GBP"])]
        IexTrader => [Query.eq("currency_code", "USD")]
    }

    trades_rls : Role -> List(Query.Predicate)
    trades_rls = |role| match role {
        Admin => []
        EmeaDesk => [Query.in_list("venue", ["NYSE", "BATS"])]
        IexTrader => [Query.eq("venue", "IEX")]
    }

    rls_badge_text : Role, Str -> Str
    rls_badge_text = |role, view_name| match (role, view_name) {
        (Admin, _) => "RLS: Unrestricted"
        (EmeaDesk, "equities") => "RLS: voting_rights = true"
        (EmeaDesk, "accounts") => "RLS: currency IN (EUR, GBP)"
        (EmeaDesk, _) => "RLS: venue IN (NYSE, BATS)"
        (IexTrader, "accounts") => "RLS: currency = USD"
        (IexTrader, "equities") => "RLS: Unrestricted"
        (IexTrader, _) => "RLS: venue = IEX"
    }
}

expect Auth.parse_role("admin") == Ok(Admin)
expect Auth.parse_role("emea_desk") == Ok(EmeaDesk)
expect Auth.parse_role("iex_trader") == Ok(IexTrader)
expect Auth.parse_role("hacker") == Err(UnknownRole("hacker"))
expect Auth.accounts_rls(EmeaDesk) == [Query.in_list("currency_code", ["EUR", "GBP"])]
expect Auth.trades_rls(IexTrader) == [Query.eq("venue", "IEX")]
expect Auth.trades_rls(Admin).len() == 0
