app [Model, program] {
    pf: platform "../platform/main.roc",
}

import pf.Event
import pf.Cmd
import pf.Sub
import pf.Html
import pf.WireJson
import pf.Query
import Domain/Grid
import Domain/Auth
import Domain/Equity
import Domain/Account
import Domain/Trade
import Domain/VenueAnalytics
import Domain/SqlWorkbench

ActiveView : [
    EquitiesView(Equity.State),
    AccountsView(Account.State),
    TradesView(Trade.State),
    VenueJoinView(VenueAnalytics.State),
    SqlWorkbenchView(SqlWorkbench.State),
]

AppError : [
    UnknownView(Str),
    UnknownFilter(Str),
    UnknownRole(Str),
    EmptyRowId,
    InvalidRowId(Str),
]

Theme : [
    System,
    Light,
    Dark,
]

Model : {
    session_id : Str,
    principal : Str,
    role : Auth.Role,
    role_locked : Bool,
    theme : Theme,
    can_live_tape : Bool,
    can_sql_query : Bool,
    active_view : ActiveView,
    grid_query_raw : Str,
    clear_seq : U64,
    active_ticket : Try(Grid.FlightTicket, [NoTicket]),
    selected_row : Try(Grid.RowId, [NoneSelected]),
    selected_row_fields : Str,
    last_error : Try({}, AppError),
}

program = {
    init,
    update,
    subscriptions,
    view,
}

# --- Row-Level Security (RLS) + Declarative Island Subscriptions ---

rls_predicates : Auth.Role, ActiveView -> List(Query.Predicate)
rls_predicates = |role, active_view| match active_view {
    EquitiesView(_) => Auth.equities_rls(role)
    AccountsView(_) => Auth.accounts_rls(role)
    TradesView(_) => Auth.trades_rls(role)
    VenueJoinView(_) => Auth.trades_rls(role)
    SqlWorkbenchView(_) => []
}

view_slug : ActiveView -> Str
view_slug = |active_view| match active_view {
    EquitiesView(_) => "equities"
    AccountsView(_) => "accounts"
    TradesView(_) => "trades"
    VenueJoinView(_) => "venue_join"
    SqlWorkbenchView(_) => "sql"
}

chart_grid_filter_only : Str -> Str
chart_grid_filter_only = |grid_query_raw|
    match WireJson.get_raw(grid_query_raw, "filter") {
        Ok(f) => {
            trimmed = f.trim()
            if trimmed.is_empty() or trimmed == "{}" {
                ""
            } else {
                "{\"sort\":[],\"filter\":${trimmed}}"
            }
        }
        Err(_) => ""
    }

grid_query_spec : Auth.Role, ActiveView, Str -> { dataset : Str, filter : Str }
grid_query_spec = |role, active_view, grid_query_raw| {
    rls = rls_predicates(role, active_view)
    match active_view {
        EquitiesView(eq) => {
            dataset: Equity.source_file,
            filter: Query.encode_filter(rls.concat(Equity.to_predicates(eq)), Equity.default_sort, grid_query_raw),
        }
        AccountsView(acc) => {
            dataset: Account.source_file,
            filter: Query.encode_filter(rls.concat(Account.to_predicates(acc)), Account.default_sort, grid_query_raw),
        }
        TradesView(tr) => {
            dataset: Trade.source_file,
            filter: Query.encode_filter_with_opts(
                rls.concat(Trade.to_predicates(tr)),
                Trade.default_sort,
                grid_query_raw,
                Trade.row_limit_to_u64(tr.row_limit),
                Trade.chunk_size_to_u64(tr.chunk_size),
            ),
        }
        VenueJoinView(va) => {
            dataset: VenueAnalytics.source_file,
            filter: Query.encode_filter_with_join(
                rls.concat(VenueAnalytics.to_predicates(va)),
                VenueAnalytics.default_sort,
                grid_query_raw,
                VenueAnalytics.row_limit_to_u64(va.row_limit),
                VenueAnalytics.join_spec,
            ),
        }
        SqlWorkbenchView(sw) => {
            dataset: SqlWorkbench.source_file,
            filter: SqlWorkbench.encode_sql_filter(SqlWorkbench.effective_sql(sw)),
        }
    }
}

# For unlimited datasets (limit == 0), sort order does NOT affect group-by totals or KPI/VWAP,
# so `#live-chart` and `#live-kpi` strip sort clauses from their subscription identity.
# The Rust host diffs subscriptions and skips redundant queries on pure table sorts.
chart_query_spec : Auth.Role, ActiveView, Str -> { dataset : Str, filter : Str }
chart_query_spec = |role, active_view, grid_query_raw| {
    rls = rls_predicates(role, active_view)
    match active_view {
        EquitiesView(eq) => {
            dataset: Equity.source_file,
            filter: Query.encode_filter(rls.concat(Equity.to_predicates(eq)), [], chart_grid_filter_only(grid_query_raw)),
        }
        AccountsView(acc) => {
            dataset: Account.source_file,
            filter: Query.encode_filter(rls.concat(Account.to_predicates(acc)), [], chart_grid_filter_only(grid_query_raw)),
        }
        TradesView(tr) => {
            limit = Trade.row_limit_to_u64(tr.row_limit)
            preds = rls.concat(Trade.to_predicates(tr))
            if limit == 0 {
                {
                    dataset: Trade.source_file,
                    filter: Query.encode_filter(preds, [], chart_grid_filter_only(grid_query_raw)),
                }
            } else {
                {
                    dataset: Trade.source_file,
                    filter: Query.encode_filter_with_opts(
                        preds,
                        Trade.default_sort,
                        grid_query_raw,
                        limit,
                        Trade.chunk_size_to_u64(tr.chunk_size),
                    ),
                }
            }
        }
        VenueJoinView(va) => {
            limit = VenueAnalytics.row_limit_to_u64(va.row_limit)
            preds = rls.concat(VenueAnalytics.to_predicates(va))
            if limit == 0 {
                {
                    dataset: VenueAnalytics.source_file,
                    filter: Query.encode_filter_with_join(
                        preds,
                        [],
                        chart_grid_filter_only(grid_query_raw),
                        0,
                        VenueAnalytics.join_spec,
                    ),
                }
            } else {
                {
                    dataset: VenueAnalytics.source_file,
                    filter: Query.encode_filter_with_join(
                        preds,
                        VenueAnalytics.default_sort,
                        grid_query_raw,
                        limit,
                        VenueAnalytics.join_spec,
                    ),
                }
            }
        }
        SqlWorkbenchView(sw) => {
            dataset: SqlWorkbench.source_file,
            filter: SqlWorkbench.encode_sql_filter(SqlWorkbench.effective_sql(sw)),
        }
    }
}

is_live_view : ActiveView -> Bool
is_live_view = |active_view| match active_view {
    TradesView(tr) => tr.live_tape
    _ => False
}

grid_subscription : Model -> Sub
grid_subscription = |model| {
    { dataset, filter } = grid_query_spec(model.role, model.active_view, model.grid_query_raw)
    (row_id_col, col_config) = match model.active_view {
        EquitiesView(_) => (Equity.row_id_col, Equity.col_config_json)
        AccountsView(_) => (Account.row_id_col, Account.col_config_json)
        TradesView(_) => (Trade.row_id_col, Trade.col_config_json)
        VenueJoinView(_) => (VenueAnalytics.row_id_col, VenueAnalytics.col_config_json)
        SqlWorkbenchView(_) => (SqlWorkbench.row_id_col, SqlWorkbench.col_config_json)
    }
    live_flag = if is_live_view(model.active_view) { "true" } else { "false" }
    Sub.island({
        id: "live-grid",
        selector: "#live-grid",
        dataset,
        filter,
        render_key: "${row_id_col}|${col_config}|${live_flag}|${model.clear_seq.to_str()}",
        html_template: view_grid_with_ticket(model, Sub.ticket_placeholder),
    })
}

kpi_subscription : Model -> Sub
kpi_subscription = |model| {
    # Shares `chart_query_spec` so `#live-kpi` and `#live-chart` reuse one HMAC ticket
    # and both skip redundant recomputation on pure unlimited table sorts.
    { dataset, filter } = chart_query_spec(model.role, model.active_view, model.grid_query_raw)
    kpi = match model.active_view {
        EquitiesView(_) => Equity.kpi_spec
        AccountsView(_) => Account.kpi_spec
        TradesView(_) => Trade.kpi_spec
        VenueJoinView(_) => VenueAnalytics.kpi_spec
        SqlWorkbenchView(_) => SqlWorkbench.kpi_spec
    }
    Sub.island({
        id: "live-kpi",
        selector: "#live-kpi",
        dataset,
        filter,
        render_key: "${kpi.price_col}|${kpi.value_col}|${kpi.value_label}",
        html_template: view_kpi_with_ticket(model, Sub.ticket_placeholder),
    })
}

chart_subscription : Model -> Sub
chart_subscription = |model| {
    { dataset, filter } = chart_query_spec(model.role, model.active_view, model.grid_query_raw)
    spec = match model.active_view {
        EquitiesView(eq) => Equity.chart_spec(eq)
        AccountsView(acc) => Account.chart_spec(acc)
        TradesView(tr) => Trade.chart_spec(tr)
        VenueJoinView(va) => VenueAnalytics.chart_spec(va)
        SqlWorkbenchView(sw) => SqlWorkbench.chart_spec(sw)
    }
    live_flag = if is_live_view(model.active_view) { "true" } else { "false" }
    Sub.island({
        id: "live-chart",
        selector: "#live-chart",
        dataset,
        filter,
        render_key: "${spec.group_by}|${spec.value_col}|${spec.active_value}|${spec.title}|${live_flag}",
        html_template: view_chart_with_ticket(model, Sub.ticket_placeholder),
    })
}

sql_editor_subscription : Model -> Sub
sql_editor_subscription = |model| {
    { dataset, filter } = grid_query_spec(model.role, model.active_view, model.grid_query_raw)
    (sql_val, explain_str, seq_str) = match model.active_view {
        SqlWorkbenchView(sw) => (sw.sql, if sw.explain { "true" } else { "false" }, sw.storage_seq.to_str())
        _ => ("", "false", "0")
    }
    role_str = Auth.role_to_str(model.role)
    Sub.island({
        id: "sql-editor",
        selector: "#sql-editor",
        dataset,
        filter,
        render_key: "${role_str}|${explain_str}|${seq_str}|${sql_val}",
        html_template: view_sql_editor_with_ticket(model, Sub.ticket_placeholder),
    })
}

# Any number of islands (1, 2, 3, 4, or N) subscribe purely as a function of `Model`.
# The host diffs identities automatically on every transition.
subscriptions : Model -> List(Sub)
subscriptions = |model| match model.active_view {
    SqlWorkbenchView(sw) =>
        if !model.can_sql_query {
            []
        } else if sw.explain {
            [
                grid_subscription(model),
                kpi_subscription(model),
                sql_editor_subscription(model),
            ]
        } else {
            [
                grid_subscription(model),
                kpi_subscription(model),
                chart_subscription(model),
                sql_editor_subscription(model),
            ]
        }
    _ => [
        grid_subscription(model),
        kpi_subscription(model),
        chart_subscription(model),
    ]
}

view_hidden_chart : Str
view_hidden_chart = Html.render(
    Html.element(
        "arrow-chart",
        [Html.id("live-chart"), Html.attr("style", "display:none")],
        [Html.div([Html.class("chart-mount")].concat(Html.ds_ignore_island), [])],
    ),
)

view_hidden_sql_editor : Str
view_hidden_sql_editor = Html.render(
    Html.element(
        "arrow-sql-editor",
        [Html.id("sql-editor"), Html.attr("ws-url", "/ws/flight"), Html.attr("active", "false"), Html.attr("style", "display:none")],
        [Html.div([Html.class("sql-cm-mount")].concat(Html.ds_ignore_island), [])],
    ),
)

view_sql_editor_with_ticket : Model, Str -> Str
view_sql_editor_with_ticket = |model, ticket_str| {
    (sql_val, explain_str, seq_str, history_json, saved_json) = match model.active_view {
        SqlWorkbenchView(sw) => (
            sw.sql,
            if sw.explain { "true" } else { "false" },
            sw.storage_seq.to_str(),
            SqlWorkbench.encode_history_json(sw.history),
            SqlWorkbench.encode_saved_json(sw.saved_queries),
        )
        _ => ("", "false", "0", "[]", "[]")
    }
    run_post = Html.ds_post_action(model.session_id, "run-sql")
    hydrate_post = Html.ds_post_action(model.session_id, "sql-hydrate")
    ticket_attr =
        if ticket_str.is_empty() {
            []
        } else {
            [Html.attr("ticket", ticket_str)]
        }
    Html.render(
        Html.element(
            "arrow-sql-editor",
            [
                Html.id("sql-editor"),
                Html.attr("ws-url", "/ws/flight"),
                Html.attr("active", "true"),
                Html.attr("sql-value", sql_val),
                Html.attr("explain", explain_str),
                Html.attr("role", Auth.role_to_str(model.role)),
                Html.attr("storage-seq", seq_str),
                Html.attr("history-json", history_json),
                Html.attr("saved-json", saved_json),
                Html.ds_on("sql-run", "\$sqlText = evt.detail.sql; \$explainMode = 'false'; ${run_post}"),
                Html.ds_on("sql-explain", "\$sqlText = evt.detail.sql; \$explainMode = 'true'; ${run_post}"),
                Html.ds_on("sql-hydrate", "\$sqlHistoryRaw = evt.detail.historyRaw; \$sqlSavedRaw = evt.detail.savedRaw; ${hydrate_post}"),
            ].concat(ticket_attr),
            [Html.div([Html.class("sql-cm-mount")].concat(Html.ds_ignore_island), [])],
        ),
    )
}

patch_chrome : Model -> List(Cmd)
patch_chrome = |model| {
    base = [
        Cmd.PatchElements({ selector: "#app-header", html: view_header(model) }),
        Cmd.PatchElements({ selector: "#view-tabs", html: view_tabs(model) }),
        Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(model) }),
        Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(model) }),
    ]
    match model.active_view {
        SqlWorkbenchView(sw) =>
            if !model.can_sql_query {
                base
                    .append(Cmd.PatchElements({ selector: "#sql-editor", html: view_hidden_sql_editor }))
                    .append(Cmd.PatchElements({ selector: "#live-chart", html: view_hidden_chart }))
                    .append(Cmd.PatchElements({ selector: "#live-kpi", html: view_kpi_with_ticket(model, "") }))
                    .append(Cmd.PatchElements({ selector: "#live-grid", html: view_grid_with_ticket(model, "") }))
            } else if sw.explain {
                base.append(Cmd.PatchElements({ selector: "#live-chart", html: view_hidden_chart }))
            } else {
                base
            }
        _ => base.append(Cmd.PatchElements({ selector: "#sql-editor", html: view_hidden_sql_editor }))
    }
}

# --- Boot Flags & URL Navigation Codec (inspired by Joy) ---

is_safe_session_byte : U8 -> Bool
is_safe_session_byte = |b|
    (b >= 48 and b <= 57) # 0-9
        or (b >= 65 and b <= 90) # A-Z
        or (b >= 97 and b <= 122) # a-z
        or b == 45 # '-'
        or b == 95 # '_'

sanitize_session_id : Str -> Str
sanitize_session_id = |raw| {
    trimmed = raw.trim()
    bytes = trimmed.to_utf8()
    if bytes.is_empty() or bytes.len() > 64 {
        "default"
    } else {
        var $ok = True
        for b in bytes {
            if !is_safe_session_byte(b) {
                $ok = False
            }
        }
        if $ok { trimmed } else { "default" }
    }
}

parse_query_pairs : Str -> List({ key : Str, val : Str })
parse_query_pairs = |raw_query| {
    stripped =
        if raw_query.starts_with("?") {
            raw_query.drop_prefix("?")
        } else {
            raw_query
        }
    if stripped.is_empty() {
        []
    } else {
        var $pairs = []
        for part in stripped.split_on("&") {
            kv = part.split_on("=")
            match (kv.get(0), kv.get(1)) {
                (Ok(k), Ok(v)) => {
                    if !k.is_empty() {
                        $pairs = $pairs.append({ key: k, val: v })
                    }
                }
                _ => {}
            }
        }
        $pairs
    }
}

hydrate_from_query : Str, Str -> (Auth.Role, ActiveView)
hydrate_from_query = |raw_query, header_role_raw| {
    pairs = parse_query_pairs(raw_query)

    # Role priority: explicit `X-Auth-Role` header overrides query param (for gateway/JWT auth).
    var $role = match Auth.parse_role(header_role_raw) {
        Ok(r) => r
        Err(_) => Admin
    }
    if header_role_raw.trim().is_empty() {
        for { key, val } in pairs {
            if key == "role" {
                match Auth.parse_role(val) {
                    Ok(r) => {
                        $role = r
                    }
                    Err(_) => {}
                }
            }
        }
    }

    # Pass 1: determine active dataset view
    var $view = EquitiesView(Equity.default_state)
    for { key, val } in pairs {
        if key == "view" {
            $view = match val.trim() {
                "accounts" => AccountsView(Account.default_state)
                "trades" => TradesView(Trade.default_state)
                "venue_join" => VenueJoinView(VenueAnalytics.default_state)
                "sql" => SqlWorkbenchView(SqlWorkbench.default_state)
                _ => EquitiesView(Equity.default_state)
            }
        }
    }

    # Pass 2: apply domain-validated filters via `apply_filter`
    for { key, val } in pairs {
        if key != "view" and key != "role" {
            match apply_filter($view, key, val) {
                Ok(next_v) => {
                    $view = next_v
                }
                Err(_) => {}
            }
        }
    }

    ($role, $view)
}

model_to_url : Auth.Role, ActiveView -> Str
model_to_url = |role, active_view| {
    role_params =
        if role != Admin {
            ["role=${Auth.role_to_str(role)}"]
        } else {
            []
        }

    view_params = match active_view {
        EquitiesView(eq) => {
            var $p = []
            if eq.share_class != AllClasses {
                $p = $p.append("share_class=${Equity.share_class_to_str(eq.share_class)}")
            }
            if eq.voting != AllVoting {
                $p = $p.append("voting=${Equity.voting_to_str(eq.voting)}")
            }
            $p
        }
        AccountsView(acc) => {
            var $p = ["view=accounts"]
            if acc.account_type != AllTypes {
                $p = $p.append("account_type=${Account.account_type_to_str(acc.account_type)}")
            }
            if acc.currency != AllCurrencies {
                $p = $p.append("currency=${Account.currency_to_str(acc.currency)}")
            }
            if acc.status != AllStatuses {
                $p = $p.append("status=${Account.status_to_str(acc.status)}")
            }
            $p
        }
        TradesView(tr) => {
            var $p = ["view=trades"]
            if tr.symbol != AllSymbols {
                $p = $p.append("symbol=${Trade.symbol_to_str(tr.symbol)}")
            }
            if tr.side != AllSides {
                $p = $p.append("side=${Trade.side_to_str(tr.side)}")
            }
            if tr.venue != AllVenues {
                $p = $p.append("venue=${Trade.venue_to_str(tr.venue)}")
            }
            if tr.row_limit != Limit5k {
                $p = $p.append("row_limit=${Trade.row_limit_to_str(tr.row_limit)}")
            }
            if tr.chunk_size != Chunk4k {
                $p = $p.append("chunk_size=${Trade.chunk_size_to_str(tr.chunk_size)}")
            }
            if tr.live_tape {
                $p = $p.append("live=on")
            }
            $p
        }
        VenueJoinView(va) => {
            var $p = ["view=venue_join"]
            if va.region != AllRegions {
                $p = $p.append("region=${VenueAnalytics.region_to_str(va.region)}")
            }
            if va.side != AllSides {
                $p = $p.append("side=${VenueAnalytics.side_to_str(va.side)}")
            }
            if va.row_limit != Limit5k {
                $p = $p.append("row_limit=${VenueAnalytics.row_limit_to_str(va.row_limit)}")
            }
            $p
        }
        SqlWorkbenchView(sw) => {
            var $p = ["view=sql"]
            if sw.preset != VenueVwap and sw.preset != Custom {
                $p = $p.append("sql_preset=${SqlWorkbench.preset_to_str(sw.preset)}")
            }
            if sw.explain {
                $p = $p.append("explain=on")
            }
            $p
        }
    }

    params = view_params.concat(role_params)
    if params.is_empty() {
        "/"
    } else {
        "/?${Str.join_with(params, "&")}"
    }
}

model_url : Model -> Str
model_url = |model| {
    base = model_to_url(model.role, model.active_view)
    match model.theme {
        System => base
        Dark =>
            if base == "/" {
                "/?theme=dark"
            } else {
                "${base}&theme=dark"
            }
        Light =>
            if base == "/" {
                "/?theme=light"
            } else {
                "${base}&theme=light"
            }
    }
}

enforce_live_cap : ActiveView, Bool -> ActiveView
enforce_live_cap = |active_view, can_live_tape|
    if can_live_tape {
        active_view
    } else {
        match active_view {
            TradesView(tr) => TradesView({ ..tr, live_tape: False })
            other => other
        }
    }

parse_theme_from_query : Str -> Theme
parse_theme_from_query = |raw_query| {
    pairs = parse_query_pairs(raw_query)
    var $theme = System
    for pair in pairs {
        if pair.key == "theme" {
            match pair.val.trim() {
                "dark" => { $theme = Dark }
                "light" => { $theme = Light }
                _ => { $theme = System }
            }
        }
    }
    $theme
}

theme_to_str : Theme -> Str
theme_to_str = |t| match t {
    System => "system"
    Light => "light"
    Dark => "dark"
}

theme_label : Theme -> Str
theme_label = |t| match t {
    System => "Theme: Auto"
    Light => "Theme: Light"
    Dark => "Theme: Dark"
}

next_theme : Theme -> Theme
next_theme = |t| match t {
    System => Dark
    Dark => Light
    Light => System
}

init : Str -> (Model, List(Cmd))
init = |flags| {
    session_id = match WireJson.get_str(flags, "session_id") {
        Ok(s) => sanitize_session_id(s)
        Err(_) => "default"
    }
    boot_query = match WireJson.get_str(flags, "query") {
        Ok(q) => q
        Err(_) => ""
    }
    header_role = match WireJson.get_str(flags, "role") {
        Ok(r) => r
        Err(_) => ""
    }
    principal = match WireJson.get_str(flags, "principal") {
        Ok(p) => p.trim()
        Err(_) => ""
    }
    role_locked = match WireJson.get_str(flags, "role_locked") {
        Ok("true") => True
        _ => False
    }
    can_live_tape = match WireJson.get_str(flags, "can_live_tape") {
        Ok("false") => False
        _ => True
    }
    can_sql_query = match WireJson.get_str(flags, "can_sql_query") {
        Ok("false") => False
        _ => True
    }
    (initial_role, raw_view) = hydrate_from_query(boot_query, header_role)
    initial_view = enforce_live_cap(raw_view, can_live_tape)
    initial_theme = parse_theme_from_query(boot_query)
    model = {
        session_id,
        principal,
        role: initial_role,
        role_locked,
        theme: initial_theme,
        can_live_tape,
        can_sql_query,
        active_view: initial_view,
        grid_query_raw: "",
        clear_seq: 0,
        active_ticket: Err(NoTicket),
        selected_row: Err(NoneSelected),
        selected_row_fields: "",
        last_error: Ok({}),
    }
    (model, patch_chrome(model))
}

update : Model, Event -> (Model, List(Cmd))
update = |model, event| match event {
    Event.HttpAction({ path: "/init", signals_json: _ }) => (
        model,
        patch_chrome(model),
    )

    Event.HttpAction({ path: "/cycle-theme", signals_json: _ }) => {
        next = { ..model, theme: next_theme(model.theme) }
        (
            next,
            [
                Cmd.PatchElements({ selector: "#app-header", html: view_header(next) }),
                Cmd.ReplaceUrl(model_url(next)),
            ],
        )
    }

    Event.HttpAction({ path: "/sync-caps", signals_json }) => {
        next_can_live = match WireJson.get_str(signals_json, "canLiveTape") {
            Ok("false") => False
            Ok("true") => True
            _ => model.can_live_tape
        }
        next_can_sql = match WireJson.get_str(signals_json, "canSqlQuery") {
            Ok("false") => False
            Ok("true") => True
            _ => model.can_sql_query
        }
        next_view = enforce_live_cap(model.active_view, next_can_live)
        next = {
            ..model,
            can_live_tape: next_can_live,
            can_sql_query: next_can_sql,
            active_view: next_view,
        }
        (next, patch_chrome(next))
    }

    Event.HttpAction({ path: "/set-role", signals_json }) => {
        if model.role_locked {
            (model, [])
        } else {
            raw_role = match WireJson.get_str(signals_json, "role") {
                Ok(r) => r
                Err(_) => signals_json
            }
            next_can_live = match WireJson.get_str(signals_json, "canLiveTape") {
                Ok("false") => False
                Ok("true") => True
                _ => model.can_live_tape
            }
            next_can_sql = match WireJson.get_str(signals_json, "canSqlQuery") {
                Ok("false") => False
                Ok("true") => True
                _ => model.can_sql_query
            }
            match Auth.parse_role(raw_role) {
                Ok(next_role) => {
                    next_view = enforce_live_cap(model.active_view, next_can_live)
                    next = {
                        ..model,
                        role: next_role,
                        can_live_tape: next_can_live,
                        can_sql_query: next_can_sql,
                        active_view: next_view,
                        selected_row: Err(NoneSelected),
                        last_error: Ok({}),
                    }
                    (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
                }
                Err(err) => {
                    next = { ..model, last_error: Err(err) }
                    (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
                }
            }
        }
    }

    Event.HttpAction({ path: "/switch-view", signals_json }) => {
        raw_view = match WireJson.get_str(signals_json, "view") {
            Ok(v) => v
            Err(_) => signals_json
        }
        match raw_view.trim() {
            "equities" => {
                next_view = EquitiesView(Equity.default_state)
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
            }
            "accounts" => {
                next_view = AccountsView(Account.default_state)
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
            }
            "trades" => {
                next_view = TradesView(Trade.default_state)
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
            }
            "venue_join" => {
                next_view = VenueJoinView(VenueAnalytics.default_state)
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
            }
            "sql" => {
                next_view = SqlWorkbenchView(SqlWorkbench.default_state)
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_url(next))))
            }
            other => {
                next = { ..model, last_error: Err(UnknownView(other)) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
        }
    }

    Event.HttpAction({ path: "/set-filter", signals_json }) => {
        key = match WireJson.get_str(signals_json, "filterKey") {
            Ok(k) => k
            Err(_) => ""
        }
        val = match WireJson.get_str(signals_json, "filterVal") {
            Ok(v) => v
            Err(_) => ""
        }
        match apply_filter(model.active_view, key, val) {
            Ok(raw_next_view) => {
                next_view = enforce_live_cap(raw_next_view, model.can_live_tape)
                next = {
                    ..model,
                    active_view: next_view,
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (
                    next,
                    [
                        Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) }),
                        Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                        Cmd.ReplaceUrl(model_url(next)),
                    ],
                )
            }
            Err(err) => {
                next = { ..model, last_error: Err(err) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
        }
    }

    Event.HttpAction({ path: "/select-row", signals_json }) => {
        raw_id = match WireJson.get_str(signals_json, "selectedRow") {
            Ok(v) => v
            Err(_) => signals_json
        }
        raw_fields = match WireJson.get_str(signals_json, "selectedRowFields") {
            Ok(v) => v
            Err(_) => ""
        }
        match Grid.RowId.parse(raw_id) {
            Ok(row_id) => {
                next = {
                    ..model,
                    selected_row: Ok(row_id),
                    selected_row_fields: raw_fields,
                    last_error: Ok({}),
                }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
            Err(err) => {
                next = { ..model, last_error: Err(err) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
        }
    }

    Event.HttpAction({ path: "/clear-selection", signals_json: _ }) => {
        next = { ..model, selected_row: Err(NoneSelected), selected_row_fields: "", last_error: Ok({}) }
        (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
    }

    Event.HttpAction({ path: "/run-sql", signals_json }) => {
        if !model.can_sql_query {
            (model, [Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(model) })])
        } else {
            raw_sql = match WireJson.get_str(signals_json, "sqlText") {
                Ok(s) => s.trim()
                Err(_) => ""
            }
            want_explain = match WireJson.get_str(signals_json, "explainMode") {
                Ok("true") => True
                _ => False
            }
            (prev_history, prev_saved, prev_seq) = match model.active_view {
                SqlWorkbenchView(sw) => (sw.history, sw.saved_queries, sw.storage_seq)
                _ => ([], [], 0.U64)
            }
            if raw_sql.is_empty() {
                (model, [])
            } else {
                next_history = SqlWorkbench.push_history(prev_history, raw_sql)
                next_view = SqlWorkbenchView({
                    preset: Custom,
                    sql: raw_sql,
                    explain: want_explain,
                    history: next_history,
                    saved_queries: prev_saved,
                    storage_seq: prev_seq + 1,
                })
                next = {
                    ..model,
                    active_view: next_view,
                    grid_query_raw: "",
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                base_cmds = [
                    Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) }),
                    Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                ]
                cmds =
                    if want_explain {
                        base_cmds.append(Cmd.PatchElements({ selector: "#live-chart", html: view_hidden_chart }))
                    } else {
                        base_cmds
                    }
                (next, cmds)
            }
        }
    }

    Event.HttpAction({ path: "/save-sql", signals_json }) => {
        if !model.can_sql_query {
            (model, [])
        } else {
            match model.active_view {
                SqlWorkbenchView(sw) => {
                    raw_sql = match WireJson.get_str(signals_json, "sqlText") {
                        Ok(s) => s.trim()
                        Err(_) => sw.sql
                    }
                    raw_name = match WireJson.get_str(signals_json, "sqlName") {
                        Ok(n) => n
                        Err(_) => ""
                    }
                    if raw_sql.is_empty() {
                        (model, [])
                    } else {
                        next_saved = SqlWorkbench.save_query(sw.saved_queries, raw_name, raw_sql)
                        next_view = SqlWorkbenchView({
                            ..sw,
                            saved_queries: next_saved,
                            storage_seq: sw.storage_seq + 1,
                        })
                        next = { ..model, active_view: next_view, last_error: Ok({}) }
                        (next, [Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) })])
                    }
                }
                _ => (model, [])
            }
        }
    }

    Event.HttpAction({ path: "/sql-hydrate", signals_json }) => {
        if !model.can_sql_query {
            (model, [])
        } else {
            match model.active_view {
                SqlWorkbenchView(sw) => {
                    if sw.storage_seq > 0 {
                        (model, [])
                    } else {
                        hist_raw = match WireJson.get_str(signals_json, "sqlHistoryRaw") {
                            Ok(s) => s
                            Err(_) => ""
                        }
                        saved_raw = match WireJson.get_str(signals_json, "sqlSavedRaw") {
                            Ok(s) => s
                            Err(_) => ""
                        }
                        hydrated_hist = SqlWorkbench.parse_hydrated_history(hist_raw)
                        hydrated_saved = SqlWorkbench.parse_hydrated_saved(saved_raw)
                        next_hist = if sw.history.is_empty() { hydrated_hist } else { sw.history }
                        next_saved = if sw.saved_queries.is_empty() { hydrated_saved } else { sw.saved_queries }
                        next_view = SqlWorkbenchView({
                            ..sw,
                            history: next_hist,
                            saved_queries: next_saved,
                        })
                        next = { ..model, active_view: next_view }
                        (next, [Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) })])
                    }
                }
                _ => (model, [])
            }
        }
    }

    Event.HttpAction({ path: "/clear-filters", signals_json: _ }) => {
        # Note: Clearing filters resets user filters ONLY; `model.role` and its mandatory
        # Row-Level Security predicates remain strictly enforced!
        reset_view = match model.active_view {
            EquitiesView(_) => EquitiesView(Equity.default_state)
            AccountsView(_) => AccountsView(Account.default_state)
            TradesView(tr) => TradesView({ ..Trade.default_state, row_limit: tr.row_limit, chunk_size: tr.chunk_size, live_tape: tr.live_tape })
            VenueJoinView(va) => VenueJoinView({ ..VenueAnalytics.default_state, row_limit: va.row_limit })
            SqlWorkbenchView(_) => SqlWorkbenchView(SqlWorkbench.default_state)
        }
        next = {
            ..model,
            active_view: reset_view,
            grid_query_raw: "",
            clear_seq: model.clear_seq + 1,
            selected_row: Err(NoneSelected),
            last_error: Ok({}),
        }
        (
            next,
            [
                Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) }),
                Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                Cmd.ReplaceUrl(model_url(next)),
            ],
        )
    }

    Event.HttpAction({ path: "/query-changed", signals_json }) => {
        raw_query = match WireJson.get_raw(signals_json, "gridQuery") {
            Ok(raw) => raw
            Err(_) => "{}"
        }
        next = { ..model, grid_query_raw: raw_query, last_error: Ok({}) }
        (
            next,
            [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })],
        )
    }

    Event.TicketMinted({ ticket }) => {
        next = { ..model, active_ticket: Ok(Grid.FlightTicket.from_host(ticket)) }
        (next, [])
    }

    _ => (model, [])
}

apply_filter : ActiveView, Str, Str -> Try(ActiveView, [UnknownFilter(Str)])
apply_filter = |active_view, key, val| match active_view {
    EquitiesView(eq) =>
        match key {
            "share_class" => {
                sc = Equity.parse_share_class(val)?
                Ok(EquitiesView({ ..eq, share_class: sc }))
            }
            "voting" => {
                vf = Equity.parse_voting(val)?
                Ok(EquitiesView({ ..eq, voting: vf }))
            }
            other => Err(UnknownFilter(other))
        }

    AccountsView(acc) =>
        match key {
            "account_type" => {
                t = Account.parse_account_type(val)?
                Ok(AccountsView({ ..acc, account_type: t }))
            }
            "currency" => {
                c = Account.parse_currency(val)?
                Ok(AccountsView({ ..acc, currency: c }))
            }
            "status" => {
                s = Account.parse_status(val)?
                Ok(AccountsView({ ..acc, status: s }))
            }
            other => Err(UnknownFilter(other))
        }

    TradesView(tr) =>
        match key {
            "symbol" => {
                s = Trade.parse_symbol(val)?
                Ok(TradesView({ ..tr, symbol: s }))
            }
            "side" => {
                s = Trade.parse_side(val)?
                Ok(TradesView({ ..tr, side: s }))
            }
            "venue" => {
                v = Trade.parse_venue(val)?
                Ok(TradesView({ ..tr, venue: v }))
            }
            "row_limit" => {
                l = Trade.parse_row_limit(val)?
                Ok(TradesView({ ..tr, row_limit: l }))
            }
            "chunk_size" => {
                c = Trade.parse_chunk_size(val)?
                Ok(TradesView({ ..tr, chunk_size: c }))
            }
            "live" => {
                live = Trade.parse_live_tape(val)?
                Ok(TradesView({ ..tr, live_tape: live }))
            }
            other => Err(UnknownFilter(other))
        }

    VenueJoinView(va) =>
        match key {
            "region" => {
                r = VenueAnalytics.parse_region(val)?
                Ok(VenueJoinView({ ..va, region: r }))
            }
            "side" => {
                s = VenueAnalytics.parse_side(val)?
                Ok(VenueJoinView({ ..va, side: s }))
            }
            "row_limit" => {
                l = VenueAnalytics.parse_row_limit(val)?
                Ok(VenueJoinView({ ..va, row_limit: l }))
            }
            other => Err(UnknownFilter(other))
        }

    SqlWorkbenchView(sw) =>
        match key {
            "sql_preset" => {
                p = SqlWorkbench.parse_preset(val)?
                Ok(SqlWorkbenchView({ ..sw, preset: p, sql: SqlWorkbench.preset_sql(p), explain: False }))
            }
            "explain" =>
                match val.trim() {
                    "on" | "true" => Ok(SqlWorkbenchView({ ..sw, explain: True }))
                    "off" | "false" => Ok(SqlWorkbenchView({ ..sw, explain: False }))
                    other => Err(UnknownFilter(other))
                }
            "sql_history" => {
                idx = match val.trim() {
                    "0" => 0.U64
                    "1" => 1.U64
                    "2" => 2.U64
                    "3" => 3.U64
                    "4" => 4.U64
                    other => return Err(UnknownFilter(other))
                }
                match sw.history.get(idx) {
                    Ok(prev_sql) => Ok(SqlWorkbenchView({ ..sw, preset: Custom, sql: prev_sql, explain: False }))
                    Err(_) => Err(UnknownFilter(val))
                }
            }
            "sql_history_clear" => Ok(SqlWorkbenchView({ ..sw, history: [], storage_seq: sw.storage_seq + 1 }))
            "sql_saved" => {
                idx = parse_small_idx(val, 12)?
                match sw.saved_queries.get(idx) {
                    Ok(saved) => Ok(SqlWorkbenchView({ ..sw, preset: Custom, sql: saved.sql, explain: False }))
                    Err(_) => Err(UnknownFilter(val))
                }
            }
            "sql_saved_delete" => {
                idx = parse_small_idx(val, 12)?
                next_saved = SqlWorkbench.delete_saved_query(sw.saved_queries, idx)
                Ok(SqlWorkbenchView({ ..sw, saved_queries: next_saved, storage_seq: sw.storage_seq + 1 }))
            }
            other => Err(UnknownFilter(other))
        }
}

parse_small_idx : Str, U64 -> Try(U64, [UnknownFilter(Str)])
parse_small_idx = |raw, max_exclusive| match raw.trim() {
    "0" => if 0 < max_exclusive { Ok(0) } else { Err(UnknownFilter(raw)) }
    "1" => if 1 < max_exclusive { Ok(1) } else { Err(UnknownFilter(raw)) }
    "2" => if 2 < max_exclusive { Ok(2) } else { Err(UnknownFilter(raw)) }
    "3" => if 3 < max_exclusive { Ok(3) } else { Err(UnknownFilter(raw)) }
    "4" => if 4 < max_exclusive { Ok(4) } else { Err(UnknownFilter(raw)) }
    "5" => if 5 < max_exclusive { Ok(5) } else { Err(UnknownFilter(raw)) }
    "6" => if 6 < max_exclusive { Ok(6) } else { Err(UnknownFilter(raw)) }
    "7" => if 7 < max_exclusive { Ok(7) } else { Err(UnknownFilter(raw)) }
    "8" => if 8 < max_exclusive { Ok(8) } else { Err(UnknownFilter(raw)) }
    "9" => if 9 < max_exclusive { Ok(9) } else { Err(UnknownFilter(raw)) }
    "10" => if 10 < max_exclusive { Ok(10) } else { Err(UnknownFilter(raw)) }
    "11" => if 11 < max_exclusive { Ok(11) } else { Err(UnknownFilter(raw)) }
    other => Err(UnknownFilter(other))
}

# --- Pure HTML Views (Typed Datastar Helpers) ---

role_btn : Str, Str, Str, Bool -> Html
role_btn = |session_id, role_val, label, is_active| {
    cls = if is_active { "role-btn active" } else { "role-btn" }
    post_expr = Html.ds_post_action(session_id, "set-role")
    Html.button(
        [
            Html.type_button,
            Html.class(cls),
            Html.aria_pressed(is_active),
            Html.ds_on("click", "\$role = '${role_val}'; ${post_expr}"),
        ],
        [Html.text(label)],
    )
}

view_header_node : Model -> Html
view_header_node = |model| {
    (title, source_file) = match model.active_view {
        EquitiesView(_) => ("Equity Explorer", Equity.source_file)
        AccountsView(_) => ("Account Explorer", Account.source_file)
        TradesView(_) => ("Trade Tape Explorer (10M Rows)", Trade.source_file)
        VenueJoinView(_) => ("Venue Analytics (DataFusion SQL Join)", "trades-10m ⋈ venues-000.csv")
        SqlWorkbenchView(_) => ("DataFusion SQL Workbench (Read-Only)", "equities · accounts · trades · venues")
    }
    rls_text = Auth.rls_badge_text(model.role, view_slug(model.active_view))
    rls_cls = if model.role == Admin { "rls-pill" } else { "rls-pill enforced" }
    sid = model.session_id

    theme_post = Html.ds_post_action(sid, "cycle-theme")
    theme_btn = Html.button(
        [
            Html.type_button,
            Html.id("theme-toggle-btn"),
            Html.class("role-btn theme-btn"),
            Html.aria_label("Toggle color scheme"),
            Html.ds_on("click", theme_post),
        ],
        [Html.text(theme_label(model.theme))],
    )

    api_guide_btn = Html.button(
        [
            Html.type_button,
            Html.id("api-guide-btn"),
            Html.class("role-btn"),
            Html.attr("commandfor", "api-guide-popover"),
            Html.attr("command", "toggle-popover"),
            Html.attr("title", "Open API, Governance & Keyboard Quick Reference"),
        ],
        [Html.text("API & Ops")],
    )

    api_guide_popover = Html.div(
        [Html.id("api-guide-popover"), Html.class("ops-popover"), Html.attr("popover", "auto")],
        [
            Html.div([Html.class("ops-popover-head")], [
                Html.strong([], [Html.text("API, Governance & Shortcuts")]),
                Html.span([Html.class("ops-role-chip")], [Html.text("Role: ${Auth.role_label(model.role)}")]),
            ]),
            Html.div([Html.class("ops-popover-section")], [
                Html.div([Html.class("ops-popover-label")], [Html.text("Observability & OpenAPI 3.1")]),
                Html.div([Html.class("ops-link-row")], [
                    Html.a([Html.href("/docs"), Html.attr("target", "_blank")], [Html.text("API Docs")]),
                    Html.a([Html.href("/openapi.json"), Html.attr("target", "_blank")], [Html.text("OpenAPI 3.1")]),
                    Html.a([Html.href("/metrics/prometheus"), Html.attr("target", "_blank")], [Html.text("Prometheus")]),
                    Html.a([Html.href("/readyz"), Html.attr("target", "_blank")], [Html.text("Readiness")]),
                    Html.a([Html.href("/api/version"), Html.attr("target", "_blank")], [Html.text("Version")]),
                    Html.a([Html.href("/api/datasets?role=${Auth.role_to_str(model.role)}"), Html.attr("target", "_blank")], [Html.text("Datasets API")]),
                    Html.a([Html.href("/api/schema?role=${Auth.role_to_str(model.role)}"), Html.attr("target", "_blank")], [Html.text("Schema API")]),
                ]),
            ]),
            Html.div([Html.class("ops-popover-section")], [
                Html.div([Html.class("ops-popover-label")], [Html.text("REST SQL & Cedar Admin Endpoints")]),
                Html.div([Html.class("ops-code-list")], [
                    Html.code([], [Html.text("POST /api/query?format=json|ndjson|csv|parquet|arrow")]),
                    Html.code([], [Html.text("GET  /api/cedar/{policies,matrix} · POST /api/cedar/reload")]),
                    Html.code([], [Html.text("POST /api/cedar/{check,validate}  · GET /audit/recent")]),
                ]),
            ]),
            Html.div([Html.class("ops-popover-foot")], [
                Html.text("Alt+1..5 switches tabs · SQL Workbench: ⌘/Ctrl+Enter executes · Esc closes"),
            ]),
        ],
    )

    admin_studio_btn =
        if model.role == Admin {
            [
                Html.button(
                    [
                        Html.type_button,
                        Html.id("cedar-editor-btn"),
                        Html.class("role-btn"),
                        Html.attr("commandfor", "cedar-admin-popover"),
                        Html.attr("command", "toggle-popover"),
                        Html.attr("title", "Open Live AWS Cedar Policy Editor & Admin Dataset Upload"),
                    ],
                    [Html.text("Cedar & Datasets")],
                ),
            ]
        } else {
            []
        }

    admin_studio_popover =
        if model.role == Admin {
            [
                Html.div(
                    [Html.id("cedar-admin-popover"), Html.class("ops-popover cedar-editor-popover"), Html.attr("popover", "auto")],
                    [
                        Html.div([Html.class("ops-popover-head")], [
                            Html.strong([], [Html.text("Admin Governance Studio · AWS Cedar & DATA_DIR")]),
                            Html.span([Html.class("ops-role-chip")], [Html.text("Admin Only")]),
                        ]),
                        Html.element(
                            "arrow-policy-editor",
                            [Html.id("policy-editor")],
                            [Html.div([Html.class("policy-cm-mount")].concat(Html.ds_ignore_island), [])],
                        ),
                    ],
                ),
            ]
        } else {
            []
        }

    Html.div(
        [Html.id("app-header"), Html.attr("data-theme", theme_to_str(model.theme))],
        [
            Html.h1([], [Html.text(title)]),
            Html.p([Html.class("subtitle")], [
                Html.text("Roc 0.1.0 TEA control plane · Generic Rust/DataFusion/Flight data plane · "),
                Html.code([], [Html.text(source_file)]),
            ]),
            Html.div(
                [Html.class("role-bar"), Html.role("group"), Html.aria_label("RBAC Role and Row-Level Security")],
                (if model.role_locked {
                    principal_label =
                        if model.principal.is_empty() {
                            Auth.role_label(model.role)
                        } else {
                            "${model.principal} · ${Auth.role_label(model.role)}"
                        }
                    [
                        Html.span([Html.class("filter-label")], [Html.text("Principal")]),
                        Html.span([Html.class("auth-principal-pill")], [Html.text("JWT: ${principal_label}")]),
                        Html.span([Html.class(rls_cls)], [Html.text(rls_text)]),
                        Html.a([Html.href("/logout"), Html.class("auth-logout-link")], [Html.text("Sign Out")]),
                    ]
                } else {
                    [
                        Html.span([Html.class("filter-label")], [Html.text("Role")]),
                        role_btn(sid, "admin", "Admin", model.role == Admin),
                        role_btn(sid, "emea_desk", "EMEA Desk", model.role == EmeaDesk),
                        role_btn(sid, "iex_trader", "IEX Trader", model.role == IexTrader),
                        Html.span([Html.class(rls_cls)], [Html.text(rls_text)]),
                    ]
                }).append(theme_btn).append(api_guide_btn).concat(admin_studio_btn),
            ),
            api_guide_popover,
        ].concat(admin_studio_popover),
    )
}

view_header : Model -> Str
view_header = |model| Html.render(view_header_node(model))

tab_button : Str, Str, Str, Str, Bool -> Html
tab_button = |session_id, view_key, shortcut_key, label, is_active| {
    cls = if is_active { "tab-btn active" } else { "tab-btn" }
    post_expr = Html.ds_post_action(session_id, "switch-view")
    Html.button(
        [
            Html.type_button,
            Html.role("tab"),
            Html.class(cls),
            Html.aria_selected(is_active),
            Html.attr("accesskey", shortcut_key),
            Html.attr("data-shortcut", shortcut_key),
            Html.ds_on("click", "\$view = '${view_key}'; ${post_expr}"),
        ],
        [Html.text(label)],
    )
}

view_tabs_node : Model -> Html
view_tabs_node = |model| {
    (is_eq, is_acc, is_tr, is_vj, is_sql) = match model.active_view {
        EquitiesView(_) => (True, False, False, False, False)
        AccountsView(_) => (False, True, False, False, False)
        TradesView(_) => (False, False, True, False, False)
        VenueJoinView(_) => (False, False, False, True, False)
        SqlWorkbenchView(_) => (False, False, False, False, True)
    }
    Html.nav(
        [Html.id("view-tabs"), Html.class("view-tabs"), Html.role("tablist"), Html.aria_label("Datasets")],
        [
            tab_button(model.session_id, "equities", "1", "Equities (equity-000.csv)", is_eq),
            tab_button(model.session_id, "accounts", "2", "Accounts (account-000.csv)", is_acc),
            tab_button(model.session_id, "trades", "3", "Trades (10M)", is_tr),
            tab_button(model.session_id, "venue_join", "4", "Venue Analytics (trades ⋈ venues)", is_vj),
            tab_button(model.session_id, "sql", "5", "SQL Workbench (DataFusion)", is_sql),
        ],
    )
}

view_tabs : Model -> Str
view_tabs = |model| Html.render(view_tabs_node(model))

filter_btn : Str, Str, Str, Str, Str, Bool -> Html
filter_btn = |session_id, filter_key, filter_val, label, variant_cls, is_active| {
    cls = if is_active { "filter-btn ${variant_cls} active" } else { "filter-btn ${variant_cls}" }
    post_expr = Html.ds_post_action(session_id, "set-filter")
    Html.button(
        [
            Html.type_button,
            Html.class(cls),
            Html.aria_pressed(is_active),
            Html.ds_on("click", "\$filterKey = '${filter_key}'; \$filterVal = '${filter_val}'; ${post_expr}"),
        ],
        [Html.text(label)],
    )
}

view_toolbar_node : Model -> Html
view_toolbar_node = |model| {
    sid = model.session_id
    groups = match model.active_view {
        EquitiesView(eq) => [
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Share class filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Share Class")]),
                    filter_btn(sid, "share_class", "all", "All Equities", "", eq.share_class == AllClasses),
                    filter_btn(sid, "share_class", "common", "Common", "", eq.share_class == Common),
                    filter_btn(sid, "share_class", "preferred", "Preferred", "", eq.share_class == Preferred),
                    filter_btn(sid, "share_class", "class_a", "Class A", "", eq.share_class == ClassA),
                    filter_btn(sid, "share_class", "class_b", "Class B", "", eq.share_class == ClassB),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Voting rights filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Voting")]),
                    filter_btn(sid, "voting", "all", "All Voting", "secondary", eq.voting == AllVoting),
                    filter_btn(sid, "voting", "voting", "Voting Only", "secondary", eq.voting == VotingOnly),
                    filter_btn(sid, "voting", "non_voting", "Non-Voting", "secondary", eq.voting == NonVoting),
                ],
            ),
        ]

        AccountsView(acc) => [
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Account type filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Account Type")]),
                    filter_btn(sid, "account_type", "all", "All Types", "", acc.account_type == AllTypes),
                    filter_btn(sid, "account_type", "custody", "Custody", "", acc.account_type == Custody),
                    filter_btn(sid, "account_type", "cash", "Cash", "", acc.account_type == Cash),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Currency filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Currency")]),
                    filter_btn(sid, "currency", "all", "All CCY", "secondary", acc.currency == AllCurrencies),
                    filter_btn(sid, "currency", "USD", "USD", "secondary", acc.currency == Usd),
                    filter_btn(sid, "currency", "EUR", "EUR", "secondary", acc.currency == Eur),
                    filter_btn(sid, "currency", "GBP", "GBP", "secondary", acc.currency == Gbp),
                    filter_btn(sid, "currency", "JPY", "JPY", "secondary", acc.currency == Jpy),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Account status filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Status")]),
                    filter_btn(sid, "status", "all", "All Statuses", "tertiary", acc.status == AllStatuses),
                    filter_btn(sid, "status", "open", "Open Only", "tertiary", acc.status == OpenOnly),
                    filter_btn(sid, "status", "closed", "Closed Only", "tertiary", acc.status == ClosedOnly),
                ],
            ),
        ]

        TradesView(tr) => [
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Symbol filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Symbol")]),
                    filter_btn(sid, "symbol", "all", "All", "", tr.symbol == AllSymbols),
                    filter_btn(sid, "symbol", "BRK", "BRK", "", tr.symbol == Brk),
                    filter_btn(sid, "symbol", "TSLA", "TSLA", "", tr.symbol == Tsla),
                    filter_btn(sid, "symbol", "AMZN", "AMZN", "", tr.symbol == Amzn),
                    filter_btn(sid, "symbol", "MSFT", "MSFT", "", tr.symbol == Msft),
                    filter_btn(sid, "symbol", "NVDA", "NVDA", "", tr.symbol == Nvda),
                    filter_btn(sid, "symbol", "AAPL", "AAPL", "", tr.symbol == Aapl),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Side filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Side")]),
                    filter_btn(sid, "side", "all", "All", "secondary", tr.side == AllSides),
                    filter_btn(sid, "side", "BUY", "BUY", "secondary", tr.side == Buy),
                    filter_btn(sid, "side", "SELL", "SELL", "secondary", tr.side == Sell),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Venue filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Venue")]),
                    filter_btn(sid, "venue", "all", "All", "tertiary", tr.venue == AllVenues),
                    filter_btn(sid, "venue", "NYSE", "NYSE", "tertiary", tr.venue == Nyse),
                    filter_btn(sid, "venue", "NASDAQ", "NASDAQ", "tertiary", tr.venue == Nasdaq),
                    filter_btn(sid, "venue", "IEX", "IEX", "tertiary", tr.venue == Iex),
                    filter_btn(sid, "venue", "BATS", "BATS", "tertiary", tr.venue == Bats),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Row limit")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Limit")]),
                    filter_btn(sid, "row_limit", "500", "500", "secondary", tr.row_limit == Limit500),
                    filter_btn(sid, "row_limit", "5000", "5k", "secondary", tr.row_limit == Limit5k),
                    filter_btn(sid, "row_limit", "50000", "50k", "secondary", tr.row_limit == Limit50k),
                    filter_btn(sid, "row_limit", "250000", "250k", "secondary", tr.row_limit == Limit250k),
                    filter_btn(sid, "row_limit", "all", "All (10M)", "secondary", tr.row_limit == Unlimited),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Chunk size")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Chunk")]),
                    filter_btn(sid, "chunk_size", "512", "512", "", tr.chunk_size == Chunk512),
                    filter_btn(sid, "chunk_size", "4096", "4k", "", tr.chunk_size == Chunk4k),
                    filter_btn(sid, "chunk_size", "16384", "16k", "", tr.chunk_size == Chunk16k),
                    filter_btn(sid, "chunk_size", "65536", "64k", "", tr.chunk_size == Chunk64k),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Live tape streaming")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Tape")]),
                    if model.can_live_tape {
                        filter_btn(
                            sid,
                            "live",
                            if tr.live_tape { "off" } else { "on" },
                            if tr.live_tape { "● Live Tape" } else { "Live Tape" },
                            "live-toggle",
                            tr.live_tape,
                        )
                    } else {
                        Html.button(
                            [
                                Html.type_button,
                                Html.class("filter-btn live-denied"),
                                Html.attr("disabled", "disabled"),
                                Html.attr("title", "Denied by AWS Cedar policy (Action::LiveTape)"),
                            ],
                            [Html.text("Live Tape (Denied · Cedar)")],
                        )
                    },
                ],
            ),
        ]

        VenueJoinView(va) => [
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Venue region filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Region")]),
                    filter_btn(sid, "region", "all", "All Regions", "", va.region == AllRegions),
                    filter_btn(sid, "region", "US-East", "US-East", "", va.region == UsEast),
                    filter_btn(sid, "region", "US-Midwest", "US-Midwest", "", va.region == UsMidwest),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Side filter")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Side")]),
                    filter_btn(sid, "side", "all", "All Sides", "secondary", va.side == AllSides),
                    filter_btn(sid, "side", "BUY", "BUY", "secondary", va.side == Buy),
                    filter_btn(sid, "side", "SELL", "SELL", "secondary", va.side == Sell),
                ],
            ),
            Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Row limit")],
                [
                    Html.span([Html.class("filter-label")], [Html.text("Limit")]),
                    filter_btn(sid, "row_limit", "5000", "5k", "tertiary", va.row_limit == Limit5k),
                    filter_btn(sid, "row_limit", "50000", "50k", "tertiary", va.row_limit == Limit50k),
                    filter_btn(sid, "row_limit", "250000", "250k", "tertiary", va.row_limit == Limit250k),
                    filter_btn(sid, "row_limit", "all", "All (10M)", "tertiary", va.row_limit == Unlimited),
                ],
            ),
        ]

        SqlWorkbenchView(sw) =>
            if !model.can_sql_query {
                [
                    Html.div(
                        [Html.class("sql-denied-banner"), Html.role("alert")],
                        [
                            Html.text("SQL Workbench Denied by AWS Cedar (Action::SqlQuery) — Switch to an authorized role or update policies/authz.cedar."),
                        ],
                    ),
                ]
            } else {
                run_post = Html.ds_post_action(sid, "run-sql")
                save_post = Html.ds_post_action(sid, "save-sql")
                set_filter_post = Html.ds_post_action(sid, "set-filter")
                saved_nodes =
                    if sw.saved_queries.is_empty() {
                        []
                    } else {
                        var $chips = [Html.span([Html.class("filter-label")], [Html.text("Saved (${sw.saved_queries.len().to_str()})")])]
                        var $sidx = 0.U64
                        for sq in sw.saved_queries {
                            idx_str = $sidx.to_str()
                            is_curr = sq.sql == sw.sql and !sw.explain
                            run_cls = if is_curr { "filter-btn saved-chip active" } else { "filter-btn saved-chip" }
                            $chips = $chips.append(
                                Html.span(
                                    [Html.class("saved-chip-group")],
                                    [
                                        Html.button(
                                            [
                                                Html.type_button,
                                                Html.class(run_cls),
                                                Html.aria_pressed(is_curr),
                                                Html.ds_on("click", "\$filterKey = 'sql_saved'; \$filterVal = '${idx_str}'; ${set_filter_post}"),
                                            ],
                                            [Html.text(sq.name)],
                                        ),
                                        Html.button(
                                            [
                                                Html.type_button,
                                                Html.class("saved-chip-del"),
                                                Html.aria_label("Delete saved query ${sq.name}"),
                                                Html.attr("title", "Delete saved query"),
                                                Html.ds_on("click", "\$filterKey = 'sql_saved_delete'; \$filterVal = '${idx_str}'; ${set_filter_post}"),
                                            ],
                                            [Html.text("×")],
                                        ),
                                    ],
                                ),
                            )
                            $sidx = $sidx + 1
                        }
                        [Html.div([Html.class("filter-group"), Html.role("group"), Html.aria_label("Saved SQL queries")], $chips)]
                    }
                history_nodes =
                    if sw.history.is_empty() {
                        []
                    } else {
                        var $chips = [Html.span([Html.class("filter-label")], [Html.text("Recent (${sw.history.len().to_str()})")])]
                        var $idx = 0.U64
                        for h_sql in sw.history {
                            $chips = $chips.append(
                                filter_btn(
                                    sid,
                                    "sql_history",
                                    $idx.to_str(),
                                    SqlWorkbench.history_label(h_sql),
                                    "history-chip",
                                    h_sql == sw.sql and !sw.explain,
                                ),
                            )
                            $idx = $idx + 1
                        }
                        $chips = $chips.append(
                            filter_btn(sid, "sql_history_clear", "1", "Clear", "clear-all", False),
                        )
                        [Html.div([Html.class("filter-group"), Html.role("group"), Html.aria_label("Recent SQL queries")], $chips)]
                    }
                explain_cls = if sw.explain { "sql-explain-btn active" } else { "sql-explain-btn" }
                [
                    Html.div(
                        [Html.class("sql-workbench-wrap")],
                        [
                            Html.div(
                                [Html.class("filter-group"), Html.role("group"), Html.aria_label("SQL query presets")],
                                [
                                    Html.span([Html.class("filter-label")], [Html.text("Presets")]),
                                    filter_btn(sid, "sql_preset", "venue_vwap", "Venue VWAP Join", "", sw.preset == VenueVwap and !sw.explain),
                                    filter_btn(sid, "sql_preset", "top_symbols", "Top Symbols", "", sw.preset == TopSymbols and !sw.explain),
                                    filter_btn(sid, "sql_preset", "account_currencies", "Accounts by Currency", "", sw.preset == AccountCurrencies and !sw.explain),
                                    filter_btn(sid, "sql_preset", "preferred_equities", "Preferred Equities", "", sw.preset == PreferredEquities and !sw.explain),
                                    filter_btn(sid, "sql_preset", "schema_catalog", "Schema Catalog", "secondary", sw.preset == SchemaCatalog and !sw.explain),
                                ]
                                    .concat(
                                        if model.role == Admin {
                                            [filter_btn(sid, "sql_preset", "audit_summary", "Cedar Audit Log", "secondary", sw.preset == AuditSummary and !sw.explain)]
                                        } else {
                                            []
                                        },
                                    )
                                    .append(
                                        Html.span([Html.class("sql-tables-hint")], [Html.text("Tables: equities, accounts, trades, venues, audit_events (Admin) · Cedar RLS+CLS scoped · ⌘/Ctrl+Enter")]),
                                    ),
                            ),
                            Html.div(
                                [Html.class("sql-actions-bar"), Html.role("group"), Html.aria_label("SQL execution actions")],
                                [
                                    Html.button(
                                        [
                                            Html.type_button,
                                            Html.id("run-sql-btn"),
                                            Html.class("sql-run-btn"),
                                            Html.ds_on("click", "\$sqlText = document.getElementById('sql-editor').value; \$explainMode = 'false'; ${run_post}"),
                                        ],
                                        [Html.text("Run SQL")],
                                    ),
                                    Html.button(
                                        [
                                            Html.type_button,
                                            Html.id("explain-sql-btn"),
                                            Html.class(explain_cls),
                                            Html.aria_pressed(sw.explain),
                                            Html.ds_on("click", "\$sqlText = document.getElementById('sql-editor').value; \$explainMode = 'true'; ${run_post}"),
                                        ],
                                        [Html.text("Explain Plan")],
                                    ),
                                    Html.button(
                                        [
                                            Html.type_button,
                                            Html.id("copy-sql-curl-btn"),
                                            Html.class("sql-explain-btn"),
                                            Html.attr("title", "Copy authenticated POST /api/query cURL command"),
                                            Html.ds_on("click", "const sql = (document.getElementById('sql-editor')?.value ?? '').trim(); const body = JSON.stringify({ sql }).replaceAll(\"'\", \"'\\\\''\"); const cmd = \"curl -sS -X POST '\" + window.location.origin + \"/api/query?format=json&role=${Auth.role_to_str(model.role)}' -H 'Content-Type: application/json' -d '\" + body + \"'\"; navigator.clipboard && navigator.clipboard.writeText(cmd); evt.target.textContent = 'Copied!'; setTimeout(() => evt.target.textContent = 'Copy cURL', 1500)"),
                                        ],
                                        [Html.text("Copy cURL")],
                                    ),
                                    Html.element(
                                        "label",
                                        [Html.attr("for", "sql-save-name"), Html.class("visually-hidden")],
                                        [Html.text("Saved query name")],
                                    ),
                                    Html.element(
                                        "input",
                                        [
                                            Html.id("sql-save-name"),
                                            Html.class("sql-save-input"),
                                            Html.attr("type", "text"),
                                            Html.attr("maxlength", "40"),
                                            Html.attr("placeholder", "Bookmark name…"),
                                            Html.aria_label("Saved query name"),
                                        ],
                                        [],
                                    ),
                                    Html.button(
                                        [
                                            Html.type_button,
                                            Html.id("save-sql-btn"),
                                            Html.class("sql-explain-btn"),
                                            Html.ds_on("click", "const nameEl = document.getElementById('sql-save-name'); \$sqlText = document.getElementById('sql-editor').value; \$sqlName = nameEl ? nameEl.value : ''; if (nameEl) nameEl.value = ''; ${save_post}"),
                                        ],
                                        [Html.text("Save Query")],
                                    ),
                                ],
                            ),
                        ].concat(saved_nodes).concat(history_nodes),
                    ),
                ]
            }
    }
    toolbar_children = match model.active_view {
        SqlWorkbenchView(_) => groups
        _ => {
            clear_post = Html.ds_post_action(sid, "clear-filters")
            clear_group = Html.div(
                [Html.class("filter-group"), Html.role("group"), Html.aria_label("Reset filters")],
                [
                    Html.button(
                        [
                            Html.type_button,
                            Html.class("filter-btn clear-all"),
                            Html.ds_on("click", clear_post),
                        ],
                        [Html.text("Clear Filters")],
                    ),
                ],
            )
            groups.append(clear_group)
        }
    }
    Html.div([Html.id("toolbar"), Html.class("toolbar")], toolbar_children)
}

view_toolbar : Model -> Str
view_toolbar = |model| Html.render(view_toolbar_node(model))

view_grid_node_with_ticket : Model, Str -> Html
view_grid_node_with_ticket = |model, ticket_str| {
    (row_id_col, col_config) = match model.active_view {
        EquitiesView(_) => (Equity.row_id_col, Equity.col_config_json)
        AccountsView(_) => (Account.row_id_col, Account.col_config_json)
        TradesView(_) => (Trade.row_id_col, Trade.col_config_json)
        VenueJoinView(_) => (VenueAnalytics.row_id_col, VenueAnalytics.col_config_json)
        SqlWorkbenchView(_) => (SqlWorkbench.row_id_col, SqlWorkbench.col_config_json)
    }

    ticket_attr =
        if ticket_str.is_empty() {
            []
        } else {
            [Html.attr("ticket", ticket_str)]
        }

    select_post = Html.ds_post_action(model.session_id, "select-row")
    query_post = Html.ds_post_action(model.session_id, "query-changed")
    live_attr = if is_live_view(model.active_view) { [Html.attr("live", "true")] } else { [Html.attr("live", "false")] }

    Html.element(
        "arrow-grid",
        [
            Html.id("live-grid"),
            Html.attr("ws-url", "/ws/flight"),
            Html.attr("row-id", row_id_col),
            Html.attr("col-config", col_config),
            Html.attr("clear-seq", model.clear_seq.to_str()),
            Html.ds_on("grid-row-selected", "\$selectedRow = evt.detail.rowId; \$selectedRowFields = evt.detail.rowFields || ''; ${select_post}"),
            Html.ds_on("grid-query-changed", "\$gridQuery = evt.detail; ${query_post}"),
        ]
        .concat(live_attr)
        .concat(ticket_attr),
        [
            Html.div([Html.class("ag-theme-quartz grid-mount")].concat(Html.ds_ignore_island), []),
        ],
    )
}

view_grid_with_ticket : Model, Str -> Str
view_grid_with_ticket = |model, ticket_str| Html.render(view_grid_node_with_ticket(model, ticket_str))

view_grid_node : Model -> Html
view_grid_node = |model| {
    t = match model.active_ticket {
        Ok(tkt) => Grid.FlightTicket.to_str(tkt)
        Err(_) => ""
    }
    view_grid_node_with_ticket(model, t)
}

view_kpi_node_with_ticket : Model, Str -> Html
view_kpi_node_with_ticket = |model, ticket_str| {
    kpi = match model.active_view {
        EquitiesView(_) => Equity.kpi_spec
        AccountsView(_) => Account.kpi_spec
        TradesView(_) => Trade.kpi_spec
        VenueJoinView(_) => VenueAnalytics.kpi_spec
        SqlWorkbenchView(_) => SqlWorkbench.kpi_spec
    }
    ticket_attr =
        if ticket_str.is_empty() {
            []
        } else {
            [Html.attr("ticket", ticket_str)]
        }

    Html.element(
        "arrow-kpi",
        [
            Html.id("live-kpi"),
            Html.attr("ws-url", "/ws/flight"),
            Html.attr("price-col", kpi.price_col),
            Html.attr("value-col", kpi.value_col),
            Html.attr("value-label", kpi.value_label),
            Html.attr("price-label", kpi.price_label),
            Html.attr("can-export", Sub.can_export_placeholder),
            Html.attr("cls-hidden", Sub.cls_hidden_placeholder),
        ]
        .concat(ticket_attr),
        [
            Html.div([Html.class("kpi-mount")].concat(Html.ds_ignore_island), []),
        ],
    )
}

view_kpi_with_ticket : Model, Str -> Str
view_kpi_with_ticket = |model, ticket_str| Html.render(view_kpi_node_with_ticket(model, ticket_str))

view_kpi_node : Model -> Html
view_kpi_node = |model| {
    t = match model.active_ticket {
        Ok(tkt) => Grid.FlightTicket.to_str(tkt)
        Err(_) => ""
    }
    view_kpi_node_with_ticket(model, t)
}

view_chart_node_with_ticket : Model, Str -> Html
view_chart_node_with_ticket = |model, ticket_str| {
    spec = match model.active_view {
        EquitiesView(eq) => Equity.chart_spec(eq)
        AccountsView(acc) => Account.chart_spec(acc)
        TradesView(tr) => Trade.chart_spec(tr)
        VenueJoinView(va) => VenueAnalytics.chart_spec(va)
        SqlWorkbenchView(sw) => SqlWorkbench.chart_spec(sw)
    }

    ticket_attr =
        if ticket_str.is_empty() {
            []
        } else {
            [Html.attr("ticket", ticket_str)]
        }

    filter_post = Html.ds_post_action(model.session_id, "set-filter")
    live_attr = if is_live_view(model.active_view) { [Html.attr("live", "true")] } else { [Html.attr("live", "false")] }

    Html.element(
        "arrow-chart",
        [
            Html.id("live-chart"),
            Html.attr("ws-url", "/ws/flight"),
            Html.attr("chart-title", spec.title),
            Html.attr("group-by", spec.group_by),
            Html.attr("value-col", spec.value_col),
            Html.attr("value-label", spec.value_label),
            Html.attr("filter-key", spec.filter_key),
            Html.attr("active-value", spec.active_value),
            Html.ds_on("chart-slice-selected", "\$filterKey = evt.detail.filterKey; \$filterVal = evt.detail.filterVal; ${filter_post}"),
        ]
        .concat(live_attr)
        .concat(ticket_attr),
        [
            Html.div([Html.class("chart-mount")].concat(Html.ds_ignore_island), []),
        ],
    )
}

view_chart_with_ticket : Model, Str -> Str
view_chart_with_ticket = |model, ticket_str| Html.render(view_chart_node_with_ticket(model, ticket_str))

view_chart_node : Model -> Html
view_chart_node = |model| {
    t = match model.active_ticket {
        Ok(tkt) => Grid.FlightTicket.to_str(tkt)
        Err(_) => ""
    }
    view_chart_node_with_ticket(model, t)
}

parse_row_detail_pairs : Str -> List({ key : Str, val : Str })
parse_row_detail_pairs = |raw| {
    if raw.trim().is_empty() {
        []
    } else {
        var $pairs = []
        for line in raw.split_on("\n") {
            if $pairs.len() < 12 {
                parts = line.split_on("=")
                match (parts.get(0), parts.get(1)) {
                    (Ok(k), Ok(v)) => {
                        ck = k.trim()
                        if !ck.is_empty() {
                            $pairs = $pairs.append({ key: ck, val: v.trim() })
                        }
                    }
                    _ => {}
                }
            }
        }
        $pairs
    }
}

view_inspector_node : Model -> Html
view_inspector_node = |model| {
    (entity_label, slice_summary) = match model.active_view {
        EquitiesView(eq) => ("Instrument", Equity.summary(eq))
        AccountsView(acc) => ("Account", Account.summary(acc))
        TradesView(tr) => ("Trade", Trade.summary(tr))
        VenueJoinView(va) => ("Trade", VenueAnalytics.summary(va))
        SqlWorkbenchView(sw) => ("Row", SqlWorkbench.summary(sw))
    }

    clear_post = Html.ds_post_action(model.session_id, "clear-selection")

    detail_pairs = parse_row_detail_pairs(model.selected_row_fields)
    detail_drawer_nodes =
        if detail_pairs.is_empty() {
            []
        } else {
            cards = detail_pairs.map(|p|
                Html.div(
                    [Html.class("row-detail-cell")],
                    [
                        Html.span([Html.class("row-detail-key")], [Html.text(p.key)]),
                        Html.code([Html.class("row-detail-val")], [Html.text(p.val)]),
                    ],
                )
            )
            [Html.div([Html.class("row-detail-grid")], cards)]
        }

    selection_nodes = match model.selected_row {
        Ok(id) => [
            Html.span([Html.class("inspector-pill")], [
                Html.text("Selected ${entity_label}: "),
                Html.strong([], [Html.code([], [Html.text(Grid.RowId.to_str(id))])]),
            ]),
            Html.button(
                [
                    Html.type_button,
                    Html.class("clear-btn"),
                    Html.ds_on("click", clear_post),
                ],
                [Html.text("Clear")],
            ),
            Html.button(
                [
                    Html.type_button,
                    Html.class("clear-btn copy-link-btn"),
                    Html.ds_on("click", "navigator.clipboard && navigator.clipboard.writeText(window.location.href); evt.target.textContent = 'Copied!'; setTimeout(() => evt.target.textContent = 'Copy Link', 1500)"),
                ],
                [Html.text("Copy Link")],
            ),
        ].concat(detail_drawer_nodes)
        Err(_) => [
            Html.span([Html.class("inspector-muted")], [
                Html.text("Click any row to inspect its ${entity_label} details."),
            ]),
            Html.button(
                [
                    Html.type_button,
                    Html.class("clear-btn copy-link-btn"),
                    Html.ds_on("click", "navigator.clipboard && navigator.clipboard.writeText(window.location.href); evt.target.textContent = 'Copied!'; setTimeout(() => evt.target.textContent = 'Copy Link', 1500)"),
                ],
                [Html.text("Copy Link")],
            ),
        ]
    }

    error_nodes = match model.last_error {
        Ok({}) => []
        Err(UnknownView(bad)) => [
            Html.span([Html.class("inspector-error")], [Html.text("Unknown view: ${bad}")]),
        ]
        Err(UnknownFilter(bad)) => [
            Html.span([Html.class("inspector-error")], [Html.text("Unknown filter: ${bad}")]),
        ]
        Err(UnknownRole(bad)) => [
            Html.span([Html.class("inspector-error")], [Html.text("Unknown role: ${bad}")]),
        ]
        Err(EmptyRowId) => [
            Html.span([Html.class("inspector-error")], [Html.text("Row ID cannot be empty.")]),
        ]
        Err(InvalidRowId(bad)) => [
            Html.span([Html.class("inspector-error")], [Html.text("Invalid row ID: ${bad}")]),
        ]
    }

    Html.section(
        [
            Html.id("inspector-panel"),
            Html.class("inspector-panel"),
            Html.aria_live("polite"),
        ],
        [
            Html.div([Html.class("inspector-left")], selection_nodes.concat(error_nodes)),
            Html.span([Html.class("inspector-meta")], [Html.text("${Auth.role_label(model.role)} · ${slice_summary}")]),
        ],
    )
}

view_inspector : Model -> Str
view_inspector = |model| Html.render(view_inspector_node(model))

view : Model -> Str
view = |model|
    Html.render(
        Html.div(
            [Html.id("app-root")],
            [
                view_tabs_node(model),
                view_toolbar_node(model),
                view_kpi_node(model),
                view_chart_node(model),
                view_grid_node(model),
                view_inspector_node(model),
            ],
        ),
    )

# --- Unit Tests (`roc test`) ---

expect {
    (m0, cmds0) = init("")
    subs0 = subscriptions(m0)
    m0.session_id == "default"
        and m0.role == Admin
        and m0.active_view == EquitiesView(Equity.default_state)
        and cmds0.len() == 5
        and subs0.len() == 3
}

expect {
    # RLS enforcement: EMEA Desk injects mandatory currency IN (EUR, GBP) on Accounts
    # and CANNOT be cleared by `/clear-filters`!
    (m0, _) = init("{\"session_id\":\"s_rls\",\"query\":\"view=accounts&currency=EUR\",\"role\":\"emea_desk\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/clear-filters", signals_json: "{}" }))
    f_after = grid_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    m1.role == EmeaDesk
        and f_after.contains("\"col\":\"currency_code\",\"op\":\"in\",\"val\":\"EUR,GBP\"")
}

expect {
    # Header role (`X-Auth-Role`) takes strict precedence over query param `?role=admin`!
    (m0, _) = init("{\"session_id\":\"s_gw\",\"query\":\"view=trades&role=admin\",\"role\":\"iex_trader\"}")
    f = grid_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    m0.role == IexTrader and f.contains("\"col\":\"venue\",\"op\":\"eq\",\"val\":\"IEX\"")
}

expect {
    # Multi-table DataFusion Join view emits generic JoinSpec in Query IR
    (m0, _) = init("{\"session_id\":\"s_j\",\"query\":\"view=venue_join&region=US-East&side=BUY\"}")
    f = grid_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    f.contains("\"rightDataset\":\"venues-000.csv\"")
        and f.contains("\"col\":\"region\",\"op\":\"eq\",\"val\":\"US-East\"")
}

expect {
    # Clear Filters resets domain filters, clears grid_query_raw, and increments clear_seq!
    (m0, _) = init("{\"session_id\":\"s1\",\"query\":\"view=accounts&currency=EUR&status=open\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/query-changed", signals_json: "{\"gridQuery\":{\"sort\":[],\"filter\":{\"account_type\":{\"type\":\"contains\",\"filter\":\"CASH\"}}}}" }))
    (m2, cmds2) = update(m1, Event.HttpAction({ path: "/clear-filters", signals_json: "{}" }))
    m2.active_view == AccountsView(Account.default_state)
        and m2.grid_query_raw == ""
        and m2.clear_seq == 1
        and cmds2.len() == 3
}

expect {
    # Pure sort on unlimited dataset (Trades All 10M) changes #live-grid
    # subscription identity while keeping #live-chart / #live-kpi unchanged!
    (m0, _) = init("{\"session_id\":\"s1\",\"query\":\"view=trades&row_limit=all\"}")
    (m1, _) = update(
        m0,
        Event.HttpAction({
            path: "/query-changed",
            signals_json: "{\"gridQuery\":{\"sort\":[{\"col\":\"price\",\"dir\":\"desc\"}],\"filter\":{}}}",
        }),
    )
    g0 = grid_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    g1 = grid_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    c0 = chart_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    g0 != g1 and c0 == c1
}

expect {
    # Column filter inside AG Grid changes BOTH #live-grid and #live-chart subscription identities!
    (m0, _) = init("")
    (m1, _) = update(
        m0,
        Event.HttpAction({
            path: "/query-changed",
            signals_json: "{\"gridQuery\":{\"sort\":[],\"filter\":{\"share_class\":{\"filterType\":\"text\",\"type\":\"contains\",\"filter\":\"PREF\"}}}}",
        }),
    )
    g0 = grid_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    g1 = grid_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    c0 = chart_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    g0 != g1 and c0 != c1
}

expect {
    # Sort on a LIMITED slice (Trades 250k top-K) DOES update #live-chart because
    # sorting changes which top-K rows enter the chart!
    (m0, _) = init("{\"session_id\":\"s1\",\"query\":\"view=trades&row_limit=250000\"}")
    (m1, _) = update(
        m0,
        Event.HttpAction({
            path: "/query-changed",
            signals_json: "{\"gridQuery\":{\"sort\":[{\"col\":\"price\",\"dir\":\"desc\"}],\"filter\":{}}}",
        }),
    )
    c0 = chart_query_spec(m0.role, m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.role, m1.active_view, m1.grid_query_raw).filter
    c0 != c1
}

expect {
    (m0, _) = init("{\"session_id\":\"s_abc123\",\"query\":\"view=trades&side=BUY&venue=IEX&row_limit=50000\"}")
    m0.session_id == "s_abc123"
        and m0.active_view == TradesView({ symbol: AllSymbols, side: Buy, venue: Iex, row_limit: Limit50k, chunk_size: Chunk4k, live_tape: False })
        and model_to_url(m0.role, m0.active_view) == "/?view=trades&side=BUY&venue=IEX&row_limit=50000"
}

expect {
    sanitize_session_id("s_deadbeef_01") == "s_deadbeef_01"
        and sanitize_session_id("bad'quote") == "default"
        and sanitize_session_id("") == "default"
}

expect {
    (m0, _) = init("")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"accounts\"}" }))
    m1.active_view == AccountsView(Account.default_state) and cmds1.len() == 6
}

expect {
    (m0, _) = init("")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"trades\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"symbol\",\"filterVal\":\"BRK\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"side\",\"filterVal\":\"BUY\"}" }))
    (m4, _) = update(m3, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"venue\",\"filterVal\":\"IEX\"}" }))
    (m5, _) = update(m4, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"row_limit\",\"filterVal\":\"50000\"}" }))
    (m6, _) = update(m5, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"chunk_size\",\"filterVal\":\"16384\"}" }))
    cmds1.len() == 6 and m6.active_view == TradesView({ symbol: Brk, side: Buy, venue: Iex, row_limit: Limit50k, chunk_size: Chunk16k, live_tape: False })
}

expect {
    (m0, _) = init("")
    (m1, _) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"accounts\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"account_type\",\"filterVal\":\"cash\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"currency\",\"filterVal\":\"EUR\"}" }))
    (m4, cmds4) = update(m3, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"status\",\"filterVal\":\"open\"}" }))
    m4.active_view == AccountsView({ account_type: Cash, currency: Eur, status: OpenOnly })
        and cmds4.len() == 3
        and model_to_url(m4.role, m4.active_view) == "/?view=accounts&account_type=cash&currency=EUR&status=open"
}

expect {
    (m0, _) = init("")
    (m1, _) = update(m0, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"share_class\",\"filterVal\":\"preferred\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"voting\",\"filterVal\":\"non_voting\"}" }))
    m2.active_view == EquitiesView({ share_class: Preferred, voting: NonVoting })
        and model_to_url(m2.role, m2.active_view) == "/?share_class=preferred&voting=non_voting"
}

expect {
    (m0, _) = init("")
    (m1, _) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"accounts\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"currency\",\"filterVal\":\"JPY\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/select-row", signals_json: "{\"selectedRow\":\"104\"}" }))
    m3.active_view == AccountsView({ account_type: AllTypes, currency: Jpy, status: AllStatuses })
        and match m3.selected_row {
            Ok(id) => Grid.RowId.to_str(id) == "104"
            Err(_) => False
        }
}

expect {
    # Cedar capability sync: when can_live_tape becomes False, live_tape is forced off
    # and the Trades toolbar renders the disabled Cedar badge instead of a live toggle.
    (m0, _) = init("{\"session_id\":\"s_cap1\",\"query\":\"view=trades&live=on\",\"can_live_tape\":\"true\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/set-role", signals_json: "{\"role\":\"emea_desk\",\"canLiveTape\":\"false\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"live\",\"filterVal\":\"on\"}" }))
    toolbar_html = view_toolbar(m2)
    kpi_html = view_kpi_with_ticket(m2, "t1")
    is_live_view(m0.active_view)
        and !is_live_view(m1.active_view)
        and !is_live_view(m2.active_view)
        and !m2.can_live_tape
        and toolbar_html.contains("Live Tape (Denied")
        and kpi_html.contains("can-export=\"__CAN_EXPORT__\"")
}

expect {
    # Live Cedar hot-reload via /sync-caps restores Live Tape capability without changing role/view.
    (m0, _) = init("{\"session_id\":\"s_cap2\",\"query\":\"view=trades\",\"can_live_tape\":\"false\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/sync-caps", signals_json: "{\"canLiveTape\":\"true\"}" }))
    !m0.can_live_tape and m1.can_live_tape and view_toolbar(m1).contains("Live Tape")
}

expect {
    # JWT-authenticated sessions lock role switching, display the verified principal badge,
    # and render a Sign Out link pointing to /logout.
    (m0, _) = init("{\"session_id\":\"s_jwt1\",\"role\":\"emea_desk\",\"principal\":\"alice@desk.io\",\"role_locked\":\"true\"}")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/set-role", signals_json: "{\"role\":\"admin\"}" }))
    hdr = view_header(m1)
    m0.role_locked
        and m1.role == EmeaDesk
        and cmds1.is_empty()
        and hdr.contains("JWT: alice@desk.io")
        and hdr.contains("href=\"/logout\"")
}

expect {
    # Cedar-gated SQL Workbench: Admin gets 2 subscriptions (grid + kpi), Run SQL, Explain Plan,
    # and session query history; when can_sql_query is False, subscriptions drop to [].
    (m0, _) = init("{\"session_id\":\"s_sql1\",\"query\":\"view=sql\",\"can_sql_query\":\"true\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/run-sql", signals_json: "{\"sqlText\":\"SELECT COUNT(*) AS n FROM equities\",\"explainMode\":\"false\"}" }))
    (m1e, _) = update(m1, Event.HttpAction({ path: "/run-sql", signals_json: "{\"sqlText\":\"SELECT * FROM accounts\",\"explainMode\":\"true\"}" }))
    (m1h, _) = update(m1e, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"sql_history\",\"filterVal\":\"1\"}" }))
    (m1c, _) = update(m1h, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"sql_history_clear\",\"filterVal\":\"1\"}" }))
    (m2, _) = update(m1c, Event.HttpAction({ path: "/set-role", signals_json: "{\"role\":\"emea_desk\",\"canSqlQuery\":\"false\"}" }))
    exp_spec = grid_query_spec(m1e.role, m1e.active_view, m1e.grid_query_raw)
    hist_spec = grid_query_spec(m1h.role, m1h.active_view, m1h.grid_query_raw)
    subscriptions(m1).len() == 4
        and subscriptions(m1e).len() == 3
        and subscriptions(m2).is_empty()
        and view_toolbar(m1).contains("Run SQL")
        and view_toolbar(m1).contains("Explain Plan")
        and view_toolbar(m1).contains("Copy cURL")
        and view_toolbar(m1e).contains("Recent (2)")
        and !view_toolbar(m1c).contains("Recent (")
        and view_sql_editor_with_ticket(m1e, "tkt_1").contains("explain=\"true\"")
        and view_sql_editor_with_ticket(m1e, "tkt_1").contains("data-ignore-morph")
        and exp_spec.filter.contains("EXPLAIN SELECT * FROM accounts")
        and hist_spec.filter.contains("SELECT COUNT(*) AS n FROM equities")
        and view_toolbar(m2).contains("SQL Workbench Denied by AWS Cedar")
}

expect {
    # Pure-Roc Theme state: hydrates ?theme=dark and cycles System -> Dark -> Light -> System
    (m0, _) = init("{\"session_id\":\"s_th1\",\"query\":\"theme=dark\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/cycle-theme", signals_json: "{}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/cycle-theme", signals_json: "{}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/cycle-theme", signals_json: "{}" }))
    m0.theme == Dark
        and m1.theme == Light
        and m2.theme == System
        and m3.theme == Dark
        and view_header(m0).contains("data-theme=\"dark\"")
        and view_header(m1).contains("data-theme=\"light\"")
        and view_header(m2).contains("data-theme=\"system\"")
}

expect {
    # Row Detail Inspector renders parsed key-value detail cells (XSS-escaped) and clears cleanly
    (m0, _) = init("{\"session_id\":\"s_det1\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/select-row", signals_json: "{\"selectedRow\":\"1000001\",\"selectedRowFields\":\"instrument_id=1000001\\nshare_class=PREFERRED\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/clear-selection", signals_json: "{}" }))
    html1 = view_inspector(m1)
    html2 = view_inspector(m2)
    html1.contains("row-detail-grid")
        and html1.contains("PREFERRED")
        and html1.contains("Copy Link")
        and !html2.contains("row-detail-grid")
        and view_header(m0).contains("commandfor=\"api-guide-popover\"")
        and view_header(m0).contains("popover=\"auto\"")
}

expect {
    # SQL Workbench URL deep-link preserves preset, explain=on, and theme across hydration & model_url
    (m0, _) = init("{\"session_id\":\"s_sql_url\",\"query\":\"view=sql&sql_preset=top_symbols&explain=on&theme=dark\",\"can_sql_query\":\"true\"}")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/cycle-theme", signals_json: "{}" }))
    model_url(m0) == "/?view=sql&sql_preset=top_symbols&explain=on&theme=dark"
        and model_url(m1) == "/?view=sql&sql_preset=top_symbols&explain=on&theme=light"
        and cmds1.len() == 2
        and subscriptions(m0).len() == 3
        and view_tabs(m0).contains("accesskey=\"5\"")
}

expect {
    # SQL Workbench Saved Queries + localStorage Hydration: save, run, delete, and hydrate cleanly
    (m0, _) = init("{\"session_id\":\"s_sql_save\",\"query\":\"view=sql\",\"can_sql_query\":\"true\"}")
    (m1, _) = update(m0, Event.HttpAction({ path: "/sql-hydrate", signals_json: "{\"sqlHistoryRaw\":\"SELECT 1\\u001eSELECT 2\",\"sqlSavedRaw\":\"Desk KPI\\u001fSELECT COUNT(*) FROM trades\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/save-sql", signals_json: "{\"sqlName\":\"Top Venues\",\"sqlText\":\"SELECT venue FROM venues\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"sql_saved\",\"filterVal\":\"0\"}" }))
    (m4, _) = update(m3, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"sql_saved_delete\",\"filterVal\":\"0\"}" }))
    tb1 = view_toolbar(m1)
    tb2 = view_toolbar(m2)
    tb4 = view_toolbar(m4)
    ed2 = view_sql_editor_with_ticket(m2, "t2")
    spec3 = grid_query_spec(m3.role, m3.active_view, m3.grid_query_raw)
    tb1.contains("Saved (1)")
        and tb1.contains("Recent (2)")
        and tb1.contains("Desk KPI")
        and tb2.contains("Saved (2)")
        and tb2.contains("Top Venues")
        and ed2.contains("storage-seq=\"1\"")
        and ed2.contains("saved-json=")
        and spec3.filter.contains("SELECT venue FROM venues")
        and tb4.contains("Saved (1)")
        and !tb4.contains("Top Venues")
}

expect {
    # Admin Governance Studio (Live Cedar Policy Editor & Dataset Upload) renders ONLY for Admin role
    (m_admin, _) = init("{\"session_id\":\"s_adm\",\"role\":\"admin\"}")
    (m_emea, _) = init("{\"session_id\":\"s_em\",\"role\":\"emea_desk\"}")
    hdr_admin = view_header(m_admin)
    hdr_emea = view_header(m_emea)
    hdr_admin.contains("id=\"cedar-editor-btn\"")
        and hdr_admin.contains("id=\"cedar-admin-popover\"")
        and hdr_admin.contains("arrow-policy-editor")
        and !hdr_emea.contains("id=\"cedar-editor-btn\"")
        and !hdr_emea.contains("arrow-policy-editor")
}
