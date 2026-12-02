app [Model, program] {
    pf: platform "../platform/main.roc",
}

import pf.Event
import pf.Cmd
import pf.Html
import pf.WireJson
import Domain/Grid

Model : {
    query : Grid.GridQuery,
    active_ticket : Try(Grid.FlightTicket, [NoTicket]),
    selected_row : Try(Grid.RowId, [NoneSelected]),
    last_error : Try({}, [UnknownDataset(Str), UnknownVotingFilter(Str), EmptyRowId, InvalidRowId(Str)]),
}

program = {
    init,
    update,
    view,
    encode_model,
    decode_model,
}

build_filter_payload : Grid.GridQuery -> Str
build_filter_payload = |query| {
    voting_str = WireJson.encode_str(Grid.voting_filter_to_str(query.voting))
    grid_query_json =
        if query.filter.trim().is_empty() {
            "{}"
        } else {
            query.filter
        }
    "{\"voting\":${voting_str},\"gridQuery\":${grid_query_json}}"
}

mint_cmd_for : Grid.GridQuery -> Cmd
mint_cmd_for = |query|
    Cmd.MintFlightTicket({
        dataset: Grid.dataset_to_str(query.dataset),
        filter: build_filter_payload(query),
    })

init : {} -> (Model, List(Cmd))
init = |{}| {
    initial_query = {
        dataset: AllEquities,
        voting: AllVoting,
        sort: [],
        filter: "",
    }
    model = {
        query: initial_query,
        active_ticket: Err(NoTicket),
        selected_row: Err(NoneSelected),
        last_error: Ok({}),
    }
    (model, [mint_cmd_for(initial_query)])
}

update : Model, Event -> (Model, List(Cmd))
update = |model, event| match event {
    Event.HttpAction({ path: "/init", signals_json: _ }) => (
        model,
        [
            Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(model) }),
            Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(model) }),
            mint_cmd_for(model.query),
        ],
    )

    Event.HttpAction({ path: "/select-dataset", signals_json }) => {
        raw_ds = match WireJson.get_str(signals_json, "dataset") {
            Ok(v) => v
            Err(_) => signals_json
        }
        match Grid.parse_dataset(raw_ds) {
            Ok(ds) => {
                next_query = { ..model.query, dataset: ds }
                next = {
                    ..model,
                    query: next_query,
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (
                    next,
                    [
                        Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) }),
                        Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                        mint_cmd_for(next_query),
                    ],
                )
            }
            Err(err) => {
                next = { ..model, last_error: Err(err) }
                (next, [Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
        }
    }

    Event.HttpAction({ path: "/select-voting", signals_json }) => {
        raw_voting = match WireJson.get_str(signals_json, "voting") {
            Ok(v) => v
            Err(_) => signals_json
        }
        match Grid.parse_voting_filter(raw_voting) {
            Ok(vf) => {
                next_query = { ..model.query, voting: vf }
                next = {
                    ..model,
                    query: next_query,
                    selected_row: Err(NoneSelected),
                    last_error: Ok({}),
                }
                (
                    next,
                    [
                        Cmd.PatchElements({ selector: "#toolbar", html: view_toolbar(next) }),
                        Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                        mint_cmd_for(next_query),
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

    Event.HttpAction({ path: "/query-changed", signals_json }) => {
        raw_query = match WireJson.get_raw(signals_json, "gridQuery") {
            Ok(raw) => raw
            Err(_) => "{}"
        }
        next_query = { ..model.query, filter: raw_query }
        next = { ..model, query: next_query, last_error: Ok({}) }
        (
            next,
            [
                Cmd.PatchElements({ selector: "#inspector-panel", html: view_inspector(next) }),
                mint_cmd_for(next_query),
            ],
        )
    }

    Event.TicketMinted({ ticket }) => {
        next = { ..model, active_ticket: Ok(Grid.FlightTicket.from_host(ticket)) }
        (next, [Cmd.PatchElements({ selector: "#live-grid", html: view_grid(next) })])
    }

    _ => (model, [])
}

encode_model : Model -> Str
encode_model = |model| {
    ds = WireJson.encode_str(Grid.dataset_to_str(model.query.dataset))
    vf = WireJson.encode_str(Grid.voting_filter_to_str(model.query.voting))
    flt = WireJson.encode_str(model.query.filter)
    tkt = match model.active_ticket {
        Ok(t) => WireJson.encode_str(Grid.FlightTicket.to_str(t))
        Err(_) => "\"\""
    }
    sel = match model.selected_row {
        Ok(id) => WireJson.encode_str(Grid.RowId.to_str(id))
        Err(_) => "\"\""
    }
    "{\"dataset\":${ds},\"voting\":${vf},\"filter\":${flt},\"ticket\":${tkt},\"selected\":${sel}}"
}

decode_model : Str -> Try(Model, [InvalidState])
decode_model = |raw| {
    ds_str = match WireJson.get_str(raw, "dataset") {
        Ok(s) => s
        Err(_) => return Err(InvalidState)
    }
    ds = match Grid.parse_dataset(ds_str) {
        Ok(d) => d
        Err(_) => return Err(InvalidState)
    }
    vf_str = match WireJson.get_str(raw, "voting") {
        Ok(s) => s
        Err(_) => "all"
    }
    vf = match Grid.parse_voting_filter(vf_str) {
        Ok(v) => v
        Err(_) => AllVoting
    }
    flt = match WireJson.get_str(raw, "filter") {
        Ok(s) => s
        Err(_) => ""
    }
    active_ticket = match WireJson.get_str(raw, "ticket") {
        Ok(s) =>
            if s.is_empty() {
                Err(NoTicket)
            } else {
                Ok(Grid.FlightTicket.from_host(s))
            }
        Err(_) => Err(NoTicket)
    }
    selected_row = match WireJson.get_str(raw, "selected") {
        Ok(s) =>
            match Grid.RowId.parse(s) {
                Ok(id) => Ok(id)
                Err(_) => Err(NoneSelected)
            }
        Err(_) => Err(NoneSelected)
    }
    Ok({
        query: {
            dataset: ds,
            voting: vf,
            sort: [],
            filter: flt,
        },
        active_ticket,
        selected_row,
        last_error: Ok({}),
    })
}

dataset_button : Grid.Dataset, Grid.Dataset -> Html
dataset_button = |current, target| {
    key = Grid.dataset_to_str(target)
    is_active = current == target
    cls = if is_active { "filter-btn active" } else { "filter-btn" }
    pressed = if is_active { "true" } else { "false" }
    Html.button(
        [
            Html.attr("type", "button"),
            Html.attr("class", cls),
            Html.attr("aria-pressed", pressed),
            Html.attr("data-on:click", "\$dataset = '${key}'; @post('/session/default/action/select-dataset')"),
        ],
        [Html.text(Grid.dataset_label(target))],
    )
}

voting_button : Grid.VotingFilter, Grid.VotingFilter -> Html
voting_button = |current, target| {
    key = Grid.voting_filter_to_str(target)
    is_active = current == target
    cls = if is_active { "filter-btn secondary active" } else { "filter-btn secondary" }
    pressed = if is_active { "true" } else { "false" }
    Html.button(
        [
            Html.attr("type", "button"),
            Html.attr("class", cls),
            Html.attr("aria-pressed", pressed),
            Html.attr("data-on:click", "\$voting = '${key}'; @post('/session/default/action/select-voting')"),
        ],
        [Html.text(Grid.voting_filter_label(target))],
    )
}

view_toolbar_node : Model -> Html
view_toolbar_node = |model|
    Html.div(
        [Html.attr("id", "toolbar"), Html.attr("class", "toolbar")],
        [
            Html.div(
                [Html.attr("class", "filter-group"), Html.attr("role", "group"), Html.attr("aria-label", "Share class filter")],
                [
                    Html.span([Html.attr("class", "filter-label")], [Html.text("Share Class")]),
                    dataset_button(model.query.dataset, AllEquities),
                    dataset_button(model.query.dataset, Common),
                    dataset_button(model.query.dataset, Preferred),
                    dataset_button(model.query.dataset, ClassA),
                    dataset_button(model.query.dataset, ClassB),
                ],
            ),
            Html.div(
                [Html.attr("class", "filter-group"), Html.attr("role", "group"), Html.attr("aria-label", "Voting rights filter")],
                [
                    Html.span([Html.attr("class", "filter-label")], [Html.text("Voting")]),
                    voting_button(model.query.voting, AllVoting),
                    voting_button(model.query.voting, VotingOnly),
                    voting_button(model.query.voting, NonVoting),
                ],
            ),
        ],
    )

view_toolbar : Model -> Str
view_toolbar = |model| Html.render(view_toolbar_node(model))

view_grid_node : Model -> Html
view_grid_node = |model| {
    ticket_attr = match model.active_ticket {
        Ok(t) => [Html.attr("ticket", Grid.FlightTicket.to_str(t))]
        Err(_) => []
    }

    Html.element(
        "arrow-grid",
        [
            Html.attr("id", "live-grid"),
            Html.attr("ws-url", "/ws/flight"),
            Html.attr("row-id", "instrument_id"),
            Html.attr("data-on:grid-row-selected", "\$selectedRow = evt.detail.rowId; @post('/session/default/action/select-row')"),
            Html.attr("data-on:grid-query-changed", "\$gridQuery = evt.detail; @post('/session/default/action/query-changed')"),
        ]
        .concat(ticket_attr),
        [
            Html.div(
                [
                    Html.attr("class", "ag-theme-quartz grid-mount"),
                    Html.attr("data-ignore-morph", ""),
                ],
                [],
            ),
        ],
    )
}

view_grid : Model -> Str
view_grid = |model| Html.render(view_grid_node(model))

view_inspector_node : Model -> Html
view_inspector_node = |model| {
    selection_nodes = match model.selected_row {
        Ok(id) => [
            Html.span([Html.attr("class", "inspector-pill")], [
                Html.text("Selected Instrument: "),
                Html.strong([], [Html.code([], [Html.text(Grid.RowId.to_str(id))])]),
            ]),
            Html.button(
                [
                    Html.attr("type", "button"),
                    Html.attr("class", "clear-btn"),
                    Html.attr("data-on:click", "@post('/session/default/action/clear-selection')"),
                ],
                [Html.text("Clear")],
            ),
        ]
        Err(_) => [
            Html.span([Html.attr("class", "inspector-muted")], [
                Html.text("Click any equity row to inspect its instrument ID."),
            ]),
        ]
    }

    error_nodes = match model.last_error {
        Ok({}) => []
        Err(UnknownDataset(bad)) => [
            Html.span([Html.attr("class", "inspector-error")], [Html.text("Unknown share class: ${bad}")]),
        ]
        Err(UnknownVotingFilter(bad)) => [
            Html.span([Html.attr("class", "inspector-error")], [Html.text("Unknown voting filter: ${bad}")]),
        ]
        Err(EmptyRowId) => [
            Html.span([Html.attr("class", "inspector-error")], [Html.text("Instrument ID cannot be empty.")]),
        ]
        Err(InvalidRowId(bad)) => [
            Html.span([Html.attr("class", "inspector-error")], [Html.text("Invalid instrument ID: ${bad}")]),
        ]
    }

    summary_node = Html.span(
        [Html.attr("class", "inspector-meta")],
        [
            Html.text("Slice: ${Grid.dataset_label(model.query.dataset)} · ${Grid.voting_filter_label(model.query.voting)}"),
        ],
    )

    Html.section(
        [
            Html.attr("id", "inspector-panel"),
            Html.attr("class", "inspector-panel"),
            Html.attr("aria-live", "polite"),
        ],
        [
            Html.div([Html.attr("class", "inspector-left")], selection_nodes.concat(error_nodes)),
            summary_node,
        ],
    )
}

view_inspector : Model -> Str
view_inspector = |model| Html.render(view_inspector_node(model))

view : Model -> Str
view = |model|
    Html.render(
        Html.div(
            [Html.attr("id", "app-root")],
            [
                view_toolbar_node(model),
                view_grid_node(model),
                view_inspector_node(model),
            ],
        ),
    )

# --- Unit Tests (`roc test`) ---

expect {
    (m0, cmds0) = init({})
    m0.query.dataset == AllEquities and m0.query.voting == AllVoting and cmds0.len() == 1
}

expect {
    (m0, _) = init({})
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/select-dataset", signals_json: "{\"dataset\":\"preferred\"}" }))
    m1.query.dataset == Preferred and cmds1.len() == 3
}

expect {
    (m0, _) = init({})
    (m1, _) = update(m0, Event.HttpAction({ path: "/select-voting", signals_json: "{\"voting\":\"non_voting\"}" }))
    m1.query.voting == NonVoting
}

expect {
    (m0, _) = init({})
    (m1, cmds1) = update(m0, Event.HttpAction({ path: "/select-row", signals_json: "{\"selectedRow\":\"1000004\"}" }))
    selected_ok = match m1.selected_row {
        Ok(id) => Grid.RowId.to_str(id) == "1000004"
        Err(_) => False
    }
    selected_ok and cmds1.len() == 1
}

expect {
    (m0, _) = init({})
    (m1, _) = update(m0, Event.HttpAction({ path: "/select-row", signals_json: "{\"selectedRow\":\"bad-id\"}" }))
    m1.selected_row == Err(NoneSelected) and m1.last_error == Err(InvalidRowId("bad-id"))
}

expect {
    (m0, _) = init({})
    (m1, cmds1) = update(m0, Event.TicketMinted({ ticket: "abc.def" }))
    ticket_ok = match m1.active_ticket {
        Ok(t) => Grid.FlightTicket.to_str(t) == "abc.def"
        Err(_) => False
    }
    ticket_ok and cmds1.len() == 1
}

expect {
    (m0, _) = init({})
    (m1, _) = update(m0, Event.HttpAction({ path: "/select-dataset", signals_json: "{\"dataset\":\"class_a\"}" }))
    (m2, _) = update(m1, Event.HttpAction({ path: "/select-row", signals_json: "{\"selectedRow\":\"1000042\"}" }))
    encoded = encode_model(m2)
    match decode_model(encoded) {
        Ok(roundtrip) =>
            roundtrip.query.dataset == ClassA
                and match roundtrip.selected_row {
                    Ok(id) => Grid.RowId.to_str(id) == "1000042"
                    Err(_) => False
                }
        Err(_) => False
    }
}
