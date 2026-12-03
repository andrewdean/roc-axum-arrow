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
import Domain/Equity
import Domain/Account
import Domain/Trade

ActiveView : [
    EquitiesView(Equity.State),
    AccountsView(Account.State),
    TradesView(Trade.State),
]

AppError : [
    UnknownView(Str),
    UnknownFilter(Str),
    EmptyRowId,
    InvalidRowId(Str),
]

Model : {
    session_id : Str,
    active_view : ActiveView,
    grid_query_raw : Str,
    clear_seq : U64,
    active_ticket : Try(Grid.FlightTicket, [NoTicket]),
    selected_row : Try(Grid.RowId, [NoneSelected]),
    last_error : Try({}, AppError),
}

program = {
    init,
    update,
    subscriptions,
    view,
}

# --- Declarative Island Subscriptions (inspired by Joy's `subscriptions`) ---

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

grid_query_spec : ActiveView, Str -> { dataset : Str, filter : Str }
grid_query_spec = |active_view, grid_query_raw| match active_view {
    EquitiesView(eq) => {
        dataset: Equity.source_file,
        filter: Query.encode_filter(Equity.to_predicates(eq), Equity.default_sort, grid_query_raw),
    }
    AccountsView(acc) => {
        dataset: Account.source_file,
        filter: Query.encode_filter(Account.to_predicates(acc), Account.default_sort, grid_query_raw),
    }
    TradesView(tr) => {
        dataset: Trade.source_file,
        filter: Query.encode_filter_with_opts(
            Trade.to_predicates(tr),
            Trade.default_sort,
            grid_query_raw,
            Trade.row_limit_to_u64(tr.row_limit),
            Trade.chunk_size_to_u64(tr.chunk_size),
        ),
    }
}

# For unlimited datasets (limit == 0), sort order does NOT affect group-by totals,
# so `#live-chart` strips sort clauses from its subscription identity. The Rust host
# diffs subscriptions and skips redundant chart queries on pure table sorts.
# When a row limit is active (e.g., Trades 250k top-K), sort order changes which rows
# enter the top-K window, so the chart subscribes to the full sorted+limited slice.
chart_query_spec : ActiveView, Str -> { dataset : Str, filter : Str }
chart_query_spec = |active_view, grid_query_raw| match active_view {
    EquitiesView(eq) => {
        dataset: Equity.source_file,
        filter: Query.encode_filter(Equity.to_predicates(eq), [], chart_grid_filter_only(grid_query_raw)),
    }
    AccountsView(acc) => {
        dataset: Account.source_file,
        filter: Query.encode_filter(Account.to_predicates(acc), [], chart_grid_filter_only(grid_query_raw)),
    }
    TradesView(tr) => {
        limit = Trade.row_limit_to_u64(tr.row_limit)
        if limit == 0 {
            {
                dataset: Trade.source_file,
                filter: Query.encode_filter(Trade.to_predicates(tr), [], chart_grid_filter_only(grid_query_raw)),
            }
        } else {
            {
                dataset: Trade.source_file,
                filter: Query.encode_filter_with_opts(
                    Trade.to_predicates(tr),
                    Trade.default_sort,
                    grid_query_raw,
                    limit,
                    Trade.chunk_size_to_u64(tr.chunk_size),
                ),
            }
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
    { dataset, filter } = grid_query_spec(model.active_view, model.grid_query_raw)
    (row_id_col, col_config) = match model.active_view {
        EquitiesView(_) => (Equity.row_id_col, Equity.col_config_json)
        AccountsView(_) => (Account.row_id_col, Account.col_config_json)
        TradesView(_) => (Trade.row_id_col, Trade.col_config_json)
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
    { dataset, filter } = chart_query_spec(model.active_view, model.grid_query_raw)
    kpi = match model.active_view {
        EquitiesView(_) => Equity.kpi_spec
        AccountsView(_) => Account.kpi_spec
        TradesView(_) => Trade.kpi_spec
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
    { dataset, filter } = chart_query_spec(model.active_view, model.grid_query_raw)
    spec = match model.active_view {
        EquitiesView(eq) => Equity.chart_spec(eq)
        AccountsView(acc) => Account.chart_spec(acc)
        TradesView(tr) => Trade.chart_spec(tr)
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

# Any number of islands (1, 2, 3, or N) subscribe purely as a function of `Model`.
# The host diffs identities automatically on every transition.
subscriptions : Model -> List(Sub)
subscriptions = |model| [
    grid_subscription(model),
    kpi_subscription(model),
    chart_subscription(model),
]

patch_chrome : Model -> List(Cmd)
patch_chrome = |model| [
    Cmd.PatchElements({ selector: "#app-header", html: view_header(model) }),
    Cmd.PatchElements({ selector: "#view-tabs", html: view_tabs(model) }),
    Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(model) }),
    Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(model) }),
]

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

hydrate_view_from_query : Str -> ActiveView
hydrate_view_from_query = |raw_query| {
    pairs = parse_query_pairs(raw_query)

    # Pass 1: determine active dataset view
    var $view = EquitiesView(Equity.default_state)
    for { key, val } in pairs {
        if key == "view" {
            $view = match val.trim() {
                "accounts" => AccountsView(Account.default_state)
                "trades" => TradesView(Trade.default_state)
                _ => EquitiesView(Equity.default_state)
            }
        }
    }

    # Pass 2: apply domain-validated filters via `apply_filter`
    for { key, val } in pairs {
        if key != "view" {
            match apply_filter($view, key, val) {
                Ok(next_v) => {
                    $view = next_v
                }
                Err(_) => {}
            }
        }
    }

    $view
}

model_to_url : ActiveView -> Str
model_to_url = |active_view| {
    params = match active_view {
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
    }
    if params.is_empty() {
        "/"
    } else {
        "/?${Str.join_with(params, "&")}"
    }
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
    initial_view = hydrate_view_from_query(boot_query)
    model = {
        session_id,
        active_view: initial_view,
        grid_query_raw: "",
        clear_seq: 0,
        active_ticket: Err(NoTicket),
        selected_row: Err(NoneSelected),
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
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_to_url(next_view))))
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
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_to_url(next_view))))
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
                (next, patch_chrome(next).append(Cmd.ReplaceUrl(model_to_url(next_view))))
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
            Ok(next_view) => {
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
                        Cmd.ReplaceUrl(model_to_url(next_view)),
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
        match Grid.RowId.parse(raw_id) {
            Ok(row_id) => {
                next = { ..model, selected_row: Ok(row_id), last_error: Ok({}) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
            Err(err) => {
                next = { ..model, last_error: Err(err) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
        }
    }

    Event.HttpAction({ path: "/clear-selection", signals_json: _ }) => {
        next = { ..model, selected_row: Err(NoneSelected), last_error: Ok({}) }
        (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
    }

    Event.HttpAction({ path: "/clear-filters", signals_json: _ }) => {
        reset_view = match model.active_view {
            EquitiesView(_) => EquitiesView(Equity.default_state)
            AccountsView(_) => AccountsView(Account.default_state)
            TradesView(tr) => TradesView({ ..Trade.default_state, row_limit: tr.row_limit, chunk_size: tr.chunk_size, live_tape: tr.live_tape })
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
                Cmd.ReplaceUrl(model_to_url(reset_view)),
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
}

# Model stays opaque in RAM as `Box(Model)` on the Rust host (zero JSON state codec!).

# --- Pure HTML Views (Typed Datastar Helpers) ---

view_header_node : Model -> Html
view_header_node = |model| {
    (title, source_file) = match model.active_view {
        EquitiesView(_) => ("Equity Explorer", Equity.source_file)
        AccountsView(_) => ("Account Explorer", Account.source_file)
        TradesView(_) => ("Trade Tape Explorer (10M Rows)", Trade.source_file)
    }
    Html.div(
        [Html.id("app-header")],
        [
            Html.h1([], [Html.text(title)]),
            Html.p([Html.class("subtitle")], [
                Html.text("Roc 0.1.0 TEA control plane · Generic Rust/Axum Arrow IPC data plane · "),
                Html.code([], [Html.text(source_file)]),
            ]),
        ],
    )
}

view_header : Model -> Str
view_header = |model| Html.render(view_header_node(model))

tab_button : Str, Str, Str, Bool -> Html
tab_button = |session_id, view_key, label, is_active| {
    cls = if is_active { "tab-btn active" } else { "tab-btn" }
    post_expr = Html.ds_post_action(session_id, "switch-view")
    Html.button(
        [
            Html.type_button,
            Html.role("tab"),
            Html.class(cls),
            Html.aria_selected(is_active),
            Html.ds_on("click", "\$view = '${view_key}'; ${post_expr}"),
        ],
        [Html.text(label)],
    )
}

view_tabs_node : Model -> Html
view_tabs_node = |model| {
    (is_eq, is_acc, is_tr) = match model.active_view {
        EquitiesView(_) => (True, False, False)
        AccountsView(_) => (False, True, False)
        TradesView(_) => (False, False, True)
    }
    Html.nav(
        [Html.id("view-tabs"), Html.class("view-tabs"), Html.role("tablist"), Html.aria_label("Datasets")],
        [
            tab_button(model.session_id, "equities", "Equities (equity-000.csv)", is_eq),
            tab_button(model.session_id, "accounts", "Accounts (account-000.csv)", is_acc),
            tab_button(model.session_id, "trades", "Trades (trades-10m.csv)", is_tr),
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
                    filter_btn(
                        sid,
                        "live",
                        if tr.live_tape { "off" } else { "on" },
                        if tr.live_tape { "● Live Tape" } else { "Live Tape" },
                        "live-toggle",
                        tr.live_tape,
                    ),
                ],
            ),
        ]
    }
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
    Html.div([Html.id("toolbar"), Html.class("toolbar")], groups.append(clear_group))
}

view_toolbar : Model -> Str
view_toolbar = |model| Html.render(view_toolbar_node(model))

view_grid_node_with_ticket : Model, Str -> Html
view_grid_node_with_ticket = |model, ticket_str| {
    (row_id_col, col_config) = match model.active_view {
        EquitiesView(_) => (Equity.row_id_col, Equity.col_config_json)
        AccountsView(_) => (Account.row_id_col, Account.col_config_json)
        TradesView(_) => (Trade.row_id_col, Trade.col_config_json)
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
            Html.ds_on("grid-row-selected", "\$selectedRow = evt.detail.rowId; ${select_post}"),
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

view_inspector_node : Model -> Html
view_inspector_node = |model| {
    (entity_label, slice_summary) = match model.active_view {
        EquitiesView(eq) => ("Instrument", Equity.summary(eq))
        AccountsView(acc) => ("Account", Account.summary(acc))
        TradesView(tr) => ("Trade", Trade.summary(tr))
    }

    clear_post = Html.ds_post_action(model.session_id, "clear-selection")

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
        ]
        Err(_) => [
            Html.span([Html.class("inspector-muted")], [
                Html.text("Click any row to inspect its ${entity_label} ID."),
            ]),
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
            Html.span([Html.class("inspector-meta")], [Html.text("Slice: ${slice_summary}")]),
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
        and m0.active_view == EquitiesView(Equity.default_state)
        and cmds0.len() == 4
        and subs0.len() == 3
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
    # Pure sort on unlimited dataset (Equities or Trades All 10M) changes #live-grid
    # subscription identity while keeping #live-chart subscription identity unchanged!
    (m0, _) = init("{\"session_id\":\"s1\",\"query\":\"view=trades&row_limit=all\"}")
    (m1, _) = update(
        m0,
        Event.HttpAction({
            path: "/query-changed",
            signals_json: "{\"gridQuery\":{\"sort\":[{\"col\":\"price\",\"dir\":\"desc\"}],\"filter\":{}}}",
        }),
    )
    g0 = grid_query_spec(m0.active_view, m0.grid_query_raw).filter
    g1 = grid_query_spec(m1.active_view, m1.grid_query_raw).filter
    c0 = chart_query_spec(m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.active_view, m1.grid_query_raw).filter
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
    g0 = grid_query_spec(m0.active_view, m0.grid_query_raw).filter
    g1 = grid_query_spec(m1.active_view, m1.grid_query_raw).filter
    c0 = chart_query_spec(m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.active_view, m1.grid_query_raw).filter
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
    c0 = chart_query_spec(m0.active_view, m0.grid_query_raw).filter
    c1 = chart_query_spec(m1.active_view, m1.grid_query_raw).filter
    c0 != c1
}

expect {
    (m0, _) = init("{\"session_id\":\"s_abc123\",\"query\":\"view=trades&side=BUY&venue=IEX&row_limit=50000\"}")
    m0.session_id == "s_abc123"
        and m0.active_view == TradesView({ symbol: AllSymbols, side: Buy, venue: Iex, row_limit: Limit50k, chunk_size: Chunk4k, live_tape: False })
        and model_to_url(m0.active_view) == "/?view=trades&side=BUY&venue=IEX&row_limit=50000"
}

expect {
    sanitize_session_id("s_deadbeef_01") == "s_deadbeef_01"
        and sanitize_session_id("bad'quote") == "default"
        and sanitize_session_id("") == "default"
}

expect {
    (m0, _) = init("")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"accounts\"}" }))
    m1.active_view == AccountsView(Account.default_state) and cmds1.len() == 5
}

expect {
    (m0, _) = init("")
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"trades\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"symbol\",\"filterVal\":\"BRK\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"side\",\"filterVal\":\"BUY\"}" }))
    (m4, _) = update(m3, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"venue\",\"filterVal\":\"IEX\"}" }))
    (m5, _) = update(m4, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"row_limit\",\"filterVal\":\"50000\"}" }))
    (m6, _) = update(m5, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"chunk_size\",\"filterVal\":\"16384\"}" }))
    cmds1.len() == 5 and m6.active_view == TradesView({ symbol: Brk, side: Buy, venue: Iex, row_limit: Limit50k, chunk_size: Chunk16k, live_tape: False })
}

expect {
    (m0, _) = init("")
    (m1, _) = update(m0, Event.HttpAction({ path: "/switch-view", signals_json: "{\"view\":\"accounts\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"account_type\",\"filterVal\":\"cash\"}" }))
    (m3, _) = update(m2, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"currency\",\"filterVal\":\"EUR\"}" }))
    (m4, cmds4) = update(m3, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"status\",\"filterVal\":\"open\"}" }))
    m4.active_view == AccountsView({ account_type: Cash, currency: Eur, status: OpenOnly })
        and cmds4.len() == 3
        and model_to_url(m4.active_view) == "/?view=accounts&account_type=cash&currency=EUR&status=open"
}

expect {
    (m0, _) = init("")
    (m1, _) = update(m0, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"share_class\",\"filterVal\":\"preferred\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/set-filter", signals_json: "{\"filterKey\":\"voting\",\"filterVal\":\"non_voting\"}" }))
    m2.active_view == EquitiesView({ share_class: Preferred, voting: NonVoting })
        and model_to_url(m2.active_view) == "/?share_class=preferred&voting=non_voting"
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
