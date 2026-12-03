// Authoritative AWS Cedar RBAC & Row-Level Security (RLS) policy set for roc-axum-arrow.
//
// Evaluated by `host/src/authz.rs` using `cedar-policy` partial evaluation:
//   - Known at ticket-mint / request time: principal (`User` in `Role`), `action`
//     (`Query`, `Export`, `LiveTape`), and `resource.dataset`.
//   - Unknown (evaluated at 10M-row scale via Arrow / DataFusion predicate pushdown):
//     row-level attributes (`resource.voting_rights`, `resource.currency_code`, `resource.venue`).

// 1. Admin: unrestricted Query, Export, LiveTape, and Read-Only SQL Workbench across every dataset.
permit(
    principal in Role::"admin",
    action in [Action::"Query", Action::"Export", Action::"LiveTape", Action::"SqlQuery"],
    resource
);

// 2. EMEA Desk: Query & Export permitted with Row-Level Security; LiveTape denied.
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

// 4. Column-Level Security (CLS): default allow column visibility for permitted rows,
//    with explicit Cedar `forbid` rules stripping sensitive columns server-side before
//    Arrow IPC serialization, Flight gRPC transfer, or CSV/Parquet export.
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

// IEX Trader cannot view proprietary venue fee schedules (`fee_bps`, `lit_market`) on Trades/Venue Join.
forbid(
    principal in Role::"iex_trader",
    action == Action::"ViewColumn",
    resource is Column
) when {
    resource.dataset == "trades-10m.csv" &&
    ["fee_bps", "lit_market"].contains(resource.column)
};
