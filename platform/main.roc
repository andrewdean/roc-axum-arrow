platform "axum-tea"
    requires {
        [Model : model] for program : {
            init : {} -> (model, List(Cmd)),
            update : model, Event -> (model, List(Cmd)),
            view : model -> Str,
            encode_model : model -> Str,
            decode_model : Str -> Try(model, [InvalidState]),
        }
    }
    exposes [
        Event,
        Cmd,
        Html,
        WireJson,
    ]
    packages {}
    provides {
        "roc_step": step_for_host,
    }
    targets: {
        inputs_dir: "targets/",
        x64glibc: { inputs: ["libhost.a", app] },
        arm64glibc: { inputs: ["libhost.a", app] },
        x64mac: { inputs: ["libhost.a", app] },
        arm64mac: { inputs: ["libhost.a", app] },
    }

import Event
import Cmd
import Html
import WireJson

step_for_host : List(U8) -> List(U8)
step_for_host = |req_bytes| {
    req_json = Str.from_utf8_lossy(req_bytes)

    state_str = match WireJson.get_str(req_json, "state_b64") {
        Ok(s) => s
        Err(_) => ""
    }

    init_fn = program.init
    update_fn = program.update
    encode_fn = program.encode_model
    decode_fn = program.decode_model

    (initial_model, init_cmds) =
        if state_str.is_empty() {
            init_fn({})
        } else {
            match decode_fn(state_str) {
                Ok(m) => (m, [])
                Err(_) => init_fn({})
            }
        }

    (next_model, step_cmds) = match parse_event(req_json) {
        Ok(event) => update_fn(initial_model, event)
        Err(_) => (initial_model, init_cmds)
    }

    next_state = encode_fn(next_model)
    resp_json = encode_step_response(next_state, step_cmds)
    resp_json.to_utf8()
}

parse_event : Str -> Try(Event, [InvalidEvent])
parse_event = |req_json| {
    event_json = match WireJson.get_raw(req_json, "event") {
        Ok(raw) => raw
        Err(_) => return Err(InvalidEvent)
    }
    event_type = match WireJson.get_str(event_json, "type") {
        Ok(t) => t
        Err(_) => return Err(InvalidEvent)
    }
    match event_type {
        "HttpAction" => {
            path = match WireJson.get_str(event_json, "path") {
                Ok(p) => p
                Err(_) => ""
            }
            signals_json = match WireJson.get_str(event_json, "signals_json") {
                Ok(s) => s
                Err(_) => "{}"
            }
            Ok(Event.HttpAction({ path, signals_json }))
        }
        "TicketMinted" => {
            ticket = match WireJson.get_str(event_json, "ticket") {
                Ok(t) => t
                Err(_) => ""
            }
            Ok(Event.TicketMinted({ ticket: ticket }))
        }
        _ => Err(InvalidEvent)
    }
}

encode_cmd : Cmd -> Str
encode_cmd = |cmd| match cmd {
    Cmd.MintFlightTicket({ dataset, filter }) =>
        "{\"type\":\"MintFlightTicket\",\"dataset\":${WireJson.encode_str(dataset)},\"filter\":${WireJson.encode_str(filter)}}"
    Cmd.PatchElements({ selector, html }) =>
        "{\"type\":\"PatchElements\",\"selector\":${WireJson.encode_str(selector)},\"html\":${WireJson.encode_str(html)}}"
}

encode_step_response : Str, List(Cmd) -> Str
encode_step_response = |next_state, cmds| {
    cmds_json = Str.join_with(cmds.map(encode_cmd), ",")
    "{\"next_state_b64\":${WireJson.encode_str(next_state)},\"cmds\":[${cmds_json}]}"
}
