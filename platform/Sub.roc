Sub := [
    Island({
        id : Str,
        selector : Str,
        dataset : Str,
        filter : Str,
        render_key : Str,
        html_template : Str,
    }),
].{
    ticket_placeholder : Str
    ticket_placeholder = "__FLIGHT_TICKET__"

    can_export_placeholder : Str
    can_export_placeholder = "__CAN_EXPORT__"

    island : {
        id : Str,
        selector : Str,
        dataset : Str,
        filter : Str,
        render_key : Str,
        html_template : Str,
    } -> Sub
    island = |cfg| Island(cfg)
}
