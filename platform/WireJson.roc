# Pure Roc 0.1.0 JSON helpers for the Rust <-> Roc FFI envelope and Datastar signals.

WireJson :: {}.{
    encode_str : Str -> Str
    encode_str = |raw| {
        bytes = raw.to_utf8()
        var $out = [34.U8]
        for b in bytes {
            if b == 34 {
                $out = $out.append(92).append(34)
            } else if b == 92 {
                $out = $out.append(92).append(92)
            } else if b == 10 {
                $out = $out.append(92).append(110)
            } else if b == 13 {
                $out = $out.append(92).append(114)
            } else if b == 9 {
                $out = $out.append(92).append(116)
            } else if b < 32 {
                $out = $out.append(32)
            } else {
                $out = $out.append(b)
            }
        }
        $out = $out.append(34)
        Str.from_utf8_lossy($out)
    }

    is_ws : U8 -> Bool
    is_ws = |b| b == 32 or b == 9 or b == 10 or b == 13

    skip_ws : List(U8), U64 -> U64
    skip_ws = |bytes, start| {
        var $i = start
        n = bytes.len()
        while $i < n {
            match bytes.get($i) {
                Ok(b) =>
                    if is_ws(b) {
                        $i = $i + 1
                    } else {
                        break
                    }
                Err(_) => break
            }
        }
        $i
    }

    hex_val : Try(U8, _) -> Try(U64, [InvalidJson])
    hex_val = |res| match res {
        Ok(b) =>
            if b >= 48 and b <= 57 {
                Ok((b - 48).to_u64())
            } else if b >= 65 and b <= 70 {
                Ok((b - 55).to_u64())
            } else if b >= 97 and b <= 102 {
                Ok((b - 87).to_u64())
            } else {
                Err(InvalidJson)
            }
        Err(_) => Err(InvalidJson)
    }

    parse_string_at : List(U8), U64 -> Try((Str, U64), [InvalidJson])
    parse_string_at = |bytes, start| {
        n = bytes.len()
        match bytes.get(start) {
            Ok(34) => {}
            _ => return Err(InvalidJson)
        }
        var $i = start + 1
        var $out = List.with_capacity(16)
        while $i < n {
            b = match bytes.get($i) {
                Ok(v) => v
                Err(_) => return Err(InvalidJson)
            }
            if b == 34 {
                return Ok((Str.from_utf8_lossy($out), $i + 1))
            } else if b == 92 {
                $i = $i + 1
                esc = match bytes.get($i) {
                    Ok(v) => v
                    Err(_) => return Err(InvalidJson)
                }
                if esc == 34 {
                    $out = $out.append(34.U8)
                    $i = $i + 1
                } else if esc == 92 {
                    $out = $out.append(92.U8)
                    $i = $i + 1
                } else if esc == 47 {
                    $out = $out.append(47.U8)
                    $i = $i + 1
                } else if esc == 110 {
                    $out = $out.append(10.U8)
                    $i = $i + 1
                } else if esc == 114 {
                    $out = $out.append(13.U8)
                    $i = $i + 1
                } else if esc == 116 {
                    $out = $out.append(9.U8)
                    $i = $i + 1
                } else if esc == 98 {
                    $out = $out.append(8.U8)
                    $i = $i + 1
                } else if esc == 102 {
                    $out = $out.append(12.U8)
                    $i = $i + 1
                } else if esc == 117 {
                    if $i + 4 >= n {
                        return Err(InvalidJson)
                    }
                    h0 = hex_val(bytes.get($i + 1))
                    h1 = hex_val(bytes.get($i + 2))
                    h2 = hex_val(bytes.get($i + 3))
                    h3 = hex_val(bytes.get($i + 4))
                    match (h0, h1, h2, h3) {
                        (Ok(a), Ok(b2), Ok(c), Ok(d)) => {
                            cp = a * 4096 + b2 * 256 + c * 16 + d
                            if cp < 128 {
                                $out = $out.append(cp.to_u8_wrap())
                            } else {
                                $out = $out.append(63.U8)
                            }
                            $i = $i + 5
                        }
                        _ => return Err(InvalidJson)
                    }
                } else {
                    $out = $out.append(esc)
                    $i = $i + 1
                }
            } else {
                $out = $out.append(b)
                $i = $i + 1
            }
        }
        Err(InvalidJson)
    }

    skip_value_at : List(U8), U64 -> Try(U64, [InvalidJson])
    skip_value_at = |bytes, start| {
        n = bytes.len()
        i0 = skip_ws(bytes, start)
        first = match bytes.get(i0) {
            Ok(v) => v
            Err(_) => return Err(InvalidJson)
        }
        if first == 34 {
            (_, next_i) = parse_string_at(bytes, i0)?
            Ok(next_i)
        } else if first == 123 or first == 91 {
            var $depth = 0.U64
            var $i = i0
            while $i < n {
                b = match bytes.get($i) {
                    Ok(v) => v
                    Err(_) => return Err(InvalidJson)
                }
                if b == 34 {
                    (_, next_i) = parse_string_at(bytes, $i)?
                    $i = next_i
                } else if b == 123 or b == 91 {
                    $depth = $depth + 1
                    $i = $i + 1
                } else if b == 125 or b == 93 {
                    if $depth == 0 {
                        return Err(InvalidJson)
                    }
                    $depth = $depth - 1
                    $i = $i + 1
                    if $depth == 0 {
                        return Ok($i)
                    }
                } else {
                    $i = $i + 1
                }
            }
            Err(InvalidJson)
        } else {
            var $i = i0
            while $i < n {
                b = match bytes.get($i) {
                    Ok(v) => v
                    Err(_) => break
                }
                if is_ws(b) or b == 44 or b == 125 or b == 93 {
                    break
                }
                $i = $i + 1
            }
            if $i == i0 {
                Err(InvalidJson)
            } else {
                Ok($i)
            }
        }
    }

    get_raw : Str, Str -> Try(Str, [NotFound, InvalidJson])
    get_raw = |json, target_key| {
        bytes = json.to_utf8()
        n = bytes.len()
        i0 = skip_ws(bytes, 0)
        match bytes.get(i0) {
            Ok(123) => {}
            _ => return Err(InvalidJson)
        }
        var $i = skip_ws(bytes, i0 + 1)
        if $i < n {
            match bytes.get($i) {
                Ok(125) => return Err(NotFound)
                _ => {}
            }
        }
        while $i < n {
            $i = skip_ws(bytes, $i)
            (key, after_key) = parse_string_at(bytes, $i)?
            colon_i = skip_ws(bytes, after_key)
            match bytes.get(colon_i) {
                Ok(58) => {}
                _ => return Err(InvalidJson)
            }
            val_start = skip_ws(bytes, colon_i + 1)
            val_end = skip_value_at(bytes, val_start)?
            if key == target_key {
                slice = bytes.sublist({ start: val_start, len: val_end - val_start })
                return Ok(Str.from_utf8_lossy(slice))
            }
            sep_i = skip_ws(bytes, val_end)
            match bytes.get(sep_i) {
                Ok(44) => {
                    $i = sep_i + 1
                }
                Ok(125) => return Err(NotFound)
                _ => return Err(InvalidJson)
            }
        }
        Err(InvalidJson)
    }

    get_str : Str, Str -> Try(Str, [NotFound, InvalidJson])
    get_str = |json, target_key| {
        raw = get_raw(json, target_key)?
        bytes = raw.to_utf8()
        (decoded, _) = parse_string_at(bytes, 0)?
        Ok(decoded)
    }
}

expect WireJson.encode_str("hello \"world\"\n\\ok") == "\"hello \\\"world\\\"\\n\\\\ok\""
expect WireJson.get_str("{\"a\":\"one\",\"b\":\"two\\\"three\"}", "b") == Ok("two\"three")
expect WireJson.get_raw("{\"nested\":{\"x\":[1,2,3]},\"after\":\"yes\"}", "nested") == Ok("{\"x\":[1,2,3]}")
expect WireJson.get_str("{\"nested\":{\"x\":[1,2,3]},\"after\":\"yes\"}", "after") == Ok("yes")
expect WireJson.get_str("{\"a\":\"one\"}", "missing") == Err(NotFound)

