// Authoritative AWS Cedar RBAC & Row-Level Security (RLS) policy set for roc-axum-arrow.
//
// Evaluated by `host/src/authz.rs` using `cedar-policy` partial evaluation:
//   - Known at ticket-mint / request time: principal (`User` in `Role`), `action`
//     (`Query`, `Export`, `LiveTape`), and `resource.dataset`.
//   - Unknown (evaluated at 10M-row scale via Arrow / DataFusion predicate pushdown):
//     row-level attributes (`resource.voting_rights`, `resource.currency_code`, `resource.venue`).

// 1. Admin: unrestricted Query, Export, LiveTape, Read-Only SQL Workbench, and Audit Log access.
permit(
    principal in Role::"admin",
    action in [Action::"Query", Action::"Export", Action::"LiveTape", Action::"SqlQuery", Action::"ViewAudit"],
    resource
);

// 2. EMEA Desk: Query & Export permitted with Row-Level Security; LiveTape denied.
//    Read-Only SQL Workbench (`__sql__`) is also permitted & exportable, with every logical
//    table (`equities`, `accounts`, `trades`, `venues`) scoped via Cedar RLS + CLS views.
permit(
    principal in Role::"emea_desk",
    action in [Action::"SqlQuery", Action::"Export"],
    resource is Row
) when {
    resource.dataset == "__sql__"
};

permit(
    principal in Role::"emea_desk",
    action in [Action::"Query", Action::"Export"],
    resource is Row
) when {
    resource.dataset == "equity-000.csv" &&
    resource.voting_rights == true
};

permit(
    principal in Role::"emea_desk",
    action in [Action::"Query", Action::"Export"],
    resource is Row
) when {
    resource.dataset == "account-000.csv" &&
    ["EUR", "GBP"].contains(resource.currency_code)
};

permit(
    principal in Role::"emea_desk",
    action in [Action::"Query", Action::"Export"],
    resource is Row
) when {
    resource.dataset == "trades-10m.csv" &&
    ["NYSE", "BATS"].contains(resource.venue)
};

// 3. IEX Trader: Query & LiveTape permitted with Row-Level Security;
//    Export permitted for Equities and USD Accounts, DENIED for the 10M trade tape.
permit(
    principal in Role::"iex_trader",
    action in [Action::"Query", Action::"Export", Action::"LiveTape"],
    resource is Row
) when {
    resource.dataset == "equity-000.csv"
};

permit(
    principal in Role::"iex_trader",
    action in [Action::"Query", Action::"Export", Action::"LiveTape"],
    resource is Row
) when {
    resource.dataset == "account-000.csv" &&
    resource.currency_code == "USD"
};

permit(
    principal in Role::"iex_trader",
    action in [Action::"Query", Action::"LiveTape"],
    resource is Row
) when {
    resource.dataset == "trades-10m.csv" &&
    resource.venue == "IEX"
};

// Reference dimension table (`venues-000.csv`): read-only Query permitted for all roles
// (while CLS rules below still strip sensitive venue columns such as `fee_bps` / `lit_market`).
permit(
    principal,
    action == Action::"Query",
    resource is Row
) when {
    resource.dataset == "venues-000.csv"
};

// 4. Column-Level Security (CLS): default allow column visibility for permitted rows,
//    with explicit Cedar `forbid` rules stripping sensitive columns server-side before
//    Arrow IPC serialization, Flight gRPC transfer, SQL Workbench views, or CSV/Parquet export.
permit(
    principal,
    action == Action::"ViewColumn",
    resource is Column
);

// EMEA Desk cannot view raw external banking account numbers on Accounts.
forbid(
    principal in Role::"emea_desk",
    action == Action::"ViewColumn",
    resource is Column
) when {
    resource.dataset == "account-000.csv" &&
    resource.column == "external_account_number"
};

// IEX Trader cannot view proprietary venue fee schedules (`fee_bps`, `lit_market`) on Trades/Venues.
forbid(
    principal in Role::"iex_trader",
    action == Action::"ViewColumn",
    resource is Column
) when {
    ["trades-10m.csv", "venues-000.csv"].contains(resource.dataset) &&
    ["fee_bps", "lit_market"].contains(resource.column)
};
