# Shared opaque domain primitives across all Arrow-backed grid views.

Grid :: {}.{
    FlightTicket :: [FlightTicket(Str)].{
        from_host : Str -> FlightTicket
        from_host = |raw| FlightTicket(raw)

        to_str : FlightTicket -> Str
        to_str = |FlightTicket(s)| s

        is_eq : FlightTicket, FlightTicket -> Bool
        is_eq = |FlightTicket(a), FlightTicket(b)| a == b
    }

    RowId :: [RowId(Str)].{
        parse : Str -> Try(RowId, [EmptyRowId, InvalidRowId(Str)])
        parse = |raw| {
            trimmed = raw.trim()
            if trimmed.is_empty() {
                Err(EmptyRowId)
            } else {
                bytes = trimmed.to_utf8()
                var $all_digits = True
                for b in bytes {
                    if b < 48 or b > 57 {
                        $all_digits = False
                        break
                    }
                }
                if $all_digits {
                    Ok(RowId(trimmed))
                } else {
                    Err(InvalidRowId(trimmed))
                }
            }
        }

        to_str : RowId -> Str
        to_str = |RowId(s)| s

        is_eq : RowId, RowId -> Bool
        is_eq = |RowId(a), RowId(b)| a == b
    }
}

expect match Grid.RowId.parse("1000000") {
    Ok(id) => Grid.RowId.to_str(id) == "1000000"
    Err(_) => False
}
expect match Grid.RowId.parse("105") {
    Ok(id) => Grid.RowId.to_str(id) == "105"
    Err(_) => False
}
expect Grid.RowId.parse("   ") == Err(EmptyRowId)
expect Grid.RowId.parse("ABC-123") == Err(InvalidRowId("ABC-123"))
