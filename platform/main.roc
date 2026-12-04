platform "axum-tea"
    requires {
        [Model : model] for program : {
            init : Str -> (model, List(Cmd)),
            update : model, Event -> (model, List(Cmd)),
            subscriptions : model -> List(Sub),
            view : model -> Str,
        }
    }
    exposes [
        Event,
        Cmd,
        Sub,
        Html,
        Wire,
        WireJson,
        Query,
    ]
    packages {}
    provides {
        "roc_init": init_for_host,
        "roc_update": update_for_host,
        "roc_drop_model": drop_model_for_host,
    }
    targets: {
        inputs_dir: "targets/",
        x64glibc: { inputs: ["Scrt1.o", "crti.o", "crtbeginS.o", "libhost.a", app, "libc.so", "libm.so", "libgcc_s.so.1", "crtendS.o", "crtn.o"] },
        arm64glibc: { inputs: ["Scrt1.o", "crti.o", "crtbeginS.o", "libhost.a", app, "libc.so", "libm.so", "libgcc_s.so.1", "crtendS.o", "crtn.o"] },
        x64mac: { inputs: ["libhost.a", app] },
        arm64mac: { inputs: ["libhost.a", app] },
    }

import Event
import Cmd
import Sub
import Html
import Wire
import WireJson
import Query

# Opaque Box(Model) + type-tagged binary Wire FFI + declarative subscriptions (inspired by Joy):
# - Rust holds `Box(Model)` as an opaque pointer per session and frees via `roc_drop_model`.
# - All FFI envelopes (events, commands, HTML patches, island subscriptions) cross as raw
#   type-tagged binary `Wire` bytes—zero JSON escaping/parsing across the FFI boundary.

init_for_host : List(U8) -> (Box(Model), List(U8))
init_for_host = |flags_wire| {
    flags = match Wire.reader(flags_wire).str() {
        Ok((s, _)) => s
        Err(_) => ""
    }
    init_fn = program.init
    subs_fn = program.subscriptions
    (model, cmds) = init_fn(flags)
    subs = subs_fn(model)
    (Box.box(model), encode_step_wire(cmds, subs))
}

update_for_host : Box(Model), List(U8) -> (Box(Model), List(U8))
update_for_host = |boxed_model, event_wire| {
    model = Box.unbox(boxed_model)
    update_fn = program.update
    subs_fn = program.subscriptions
    (next_model, cmds) = match decode_event_wire(event_wire) {
        Ok(event) => update_fn(model, event)
        Err(_) => (model, [])
    }
    subs = subs_fn(next_model)
    (Box.box(next_model), encode_step_wire(cmds, subs))
}

drop_model_for_host : Box(Model) -> {}
drop_model_for_host = |_| {}

# Event tags matching `host/src/ffi.rs`
event_http_action : U8
event_http_action = 1

event_ticket_minted : U8
event_ticket_minted = 2

decode_event_wire : List(U8) -> Try(Event, [InvalidEvent])
decode_event_wire = |bytes| {
    (tag, r1) = match Wire.reader(bytes).u8() {
        Ok(pair) => pair
        Err(_) => return Err(InvalidEvent)
    }
    if tag == event_http_action {
        (path, r2) = match r1.str() {
            Ok(pair) => pair
            Err(_) => return Err(InvalidEvent)
        }
        (signals_json, _) = match r2.str() {
            Ok(pair) => pair
            Err(_) => return Err(InvalidEvent)
        }
        Ok(Event.HttpAction({ path, signals_json }))
    } else if tag == event_ticket_minted {
        (ticket, _) = match r1.str() {
            Ok(pair) => pair
            Err(_) => return Err(InvalidEvent)
        }
        Ok(Event.TicketMinted({ ticket: ticket }))
    } else {
        Err(InvalidEvent)
    }
}

# Command tags matching `host/src/ffi.rs`
cmd_mint_flight_ticket : U8
cmd_mint_flight_ticket = 1

cmd_patch_elements : U8
cmd_patch_elements = 2

cmd_replace_url : U8
cmd_replace_url = 3

# Subscription tags matching `host/src/ffi.rs`
sub_island : U8
sub_island = 1

encode_step_wire : List(Cmd), List(Sub) -> List(U8)
encode_step_wire = |cmds, subs| {
    var $w = Wire.writer({}).u32(cmds.len().to_u32_wrap())
    for cmd in cmds {
        $w = match cmd {
            Cmd.MintFlightTicket({ dataset, filter }) =>
                $w.u8(cmd_mint_flight_ticket).str(dataset).str(filter)
            Cmd.PatchElements({ selector, html }) =>
                $w.u8(cmd_patch_elements).str(selector).str(html)
            Cmd.ReplaceUrl(url) =>
                $w.u8(cmd_replace_url).str(url)
        }
    }
    $w = $w.u32(subs.len().to_u32_wrap())
    for sub in subs {
        $w = match sub {
            Sub.Island({ id, selector, dataset, filter, render_key, html_template }) =>
                $w
                .u8(sub_island)
                .str(id)
                .str(selector)
                .str(dataset)
                .str(filter)
                .str(render_key)
                .str(html_template)
        }
    }
    $w.done()
}
