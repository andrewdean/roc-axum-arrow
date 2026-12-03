## Type-tagged binary wire codec for the Rust <-> Roc FFI boundary (inspired by Joy's Wire).
## Every encoded value is prefixed with a 1-byte type tag so any host/platform schema drift
## fails loudly with a pinpoint `WireMismatch` instead of silently decoding wrong data.
Wire := [].{
    Problem : [
        WireEnded,
        WireMismatch({ value : U64, wanted : Str, found : Str }),
    ]

    Writer :: List(U8).{
        u8 : Wire.Writer, U8 -> Wire.Writer
        u8 = |Writer.(buf), n| Writer.(buf.append(tag_u8).append(n))

        bool : Wire.Writer, Bool -> Wire.Writer
        bool = |Writer.(buf), b| Writer.(buf.append(tag_bool).append(if b { 1 } else { 0 }))

        u32 : Wire.Writer, U32 -> Wire.Writer
        u32 = |Writer.(buf), n| Writer.(buf.append(tag_u32).concat(le_bytes(n.to_u64(), 4)))

        u64 : Wire.Writer, U64 -> Wire.Writer
        u64 = |Writer.(buf), n| Writer.(buf.append(tag_u64).concat(le_bytes(n, 8)))

        bytes : Wire.Writer, List(U8) -> Wire.Writer
        bytes = |Writer.(buf), b| Writer.(buf.append(tag_bytes).concat(le_bytes(b.len(), 4)).concat(b))

        str : Wire.Writer, Str -> Wire.Writer
        str = |Writer.(buf), s| {
            b = s.to_utf8()
            Writer.(buf.append(tag_str).concat(le_bytes(b.len(), 4)).concat(b))
        }

        done : Wire.Writer -> List(U8)
        done = |Writer.(buf)| buf
    }

    Reader :: { bytes : List(U8), at : U64, read : U64 }.{
        u8 : Wire.Reader -> Try((U8, Wire.Reader), Wire.Problem)
        u8 = |r| {
            (n, next) = read_le(expect_tag(r, tag_u8)?, 1)?
            Ok((n.to_u8_wrap(), next))
        }

        bool : Wire.Reader -> Try((Bool, Wire.Reader), Wire.Problem)
        bool = |r| {
            (n, next) = read_le(expect_tag(r, tag_bool)?, 1)?
            Ok((n != 0, next))
        }

        u32 : Wire.Reader -> Try((U32, Wire.Reader), Wire.Problem)
        u32 = |r| {
            (n, next) = read_le(expect_tag(r, tag_u32)?, 4)?
            Ok((n.to_u32_wrap(), next))
        }

        u64 : Wire.Reader -> Try((U64, Wire.Reader), Wire.Problem)
        u64 = |r| read_le(expect_tag(r, tag_u64)?, 8)

        bytes : Wire.Reader -> Try((List(U8), Wire.Reader), Wire.Problem)
        bytes = |r| read_sized(expect_tag(r, tag_bytes)?)

        str : Wire.Reader -> Try((Str, Wire.Reader), Wire.Problem)
        str = |r| {
            (b, next) = read_sized(expect_tag(r, tag_str)?)?
            Ok((Str.from_utf8_lossy(b), next))
        }
    }

    writer : {} -> Wire.Writer
    writer = |{}| Writer.([])

    reader : List(U8) -> Wire.Reader
    reader = |bytes| Reader.({ bytes, at: 0, read: 0 })
}

# Shared 1-byte tags matching `host/src/wire.rs`.
tag_u8 : U8
tag_u8 = 1

tag_u32 : U8
tag_u32 = 3

tag_u64 : U8
tag_u64 = 4

tag_bool : U8
tag_bool = 7

tag_bytes : U8
tag_bytes = 8

tag_str : U8
tag_str = 9

tag_name : U8 -> Str
tag_name = |t| match t {
    1 => "u8"
    3 => "u32"
    4 => "u64"
    7 => "bool"
    8 => "bytes"
    9 => "str"
    _ => "unknown"
}

le_bytes : U64, U64 -> List(U8)
le_bytes = |val, count| {
    var $out = List.with_capacity(count)
    var $i = 0
    while $i < count {
        shift = ($i * 8).to_u8_wrap()
        $out = $out.append(val.shr_zf_wrap(shift).to_u8_wrap())
        $i = $i + 1
    }
    $out
}

expect_tag : Wire.Reader, U8 -> Try(Wire.Reader, Wire.Problem)
expect_tag = |Reader.({ bytes, at, read }), wanted|
    match bytes.get(at) {
        Ok(found) =>
            if found == wanted {
                Ok(Reader.({ bytes, at: at + 1, read: read + 1 }))
            } else {
                Err(WireMismatch({ value: read + 1, wanted: tag_name(wanted), found: tag_name(found) }))
            }
        Err(_) => Err(WireEnded)
    }

read_le : Wire.Reader, U64 -> Try((U64, Wire.Reader), Wire.Problem)
read_le = |Reader.({ bytes, at, read }), count|
    if at + count > bytes.len() {
        Err(WireEnded)
    } else {
        var $val = 0.U64
        var $i = 0
        while $i < count {
            b = match bytes.get(at + $i) {
                Ok(x) => x.to_u64()
                Err(_) => 0
            }
            shift = ($i * 8).to_u8_wrap()
            $val = $val.bitwise_or(b.shl_wrap(shift))
            $i = $i + 1
        }
        Ok(($val, Reader.({ bytes, at: at + count, read })))
    }

read_sized : Wire.Reader -> Try((List(U8), Wire.Reader), Wire.Problem)
read_sized = |r| {
    (len, Reader.({ bytes, at, read })) = read_le(r, 4)?
    if at + len > bytes.len() {
        Err(WireEnded)
    } else {
        slice = bytes.sublist({ start: at, len })
        Ok((slice, Reader.({ bytes, at: at + len, read })))
    }
}

expect {
    encoded = Wire.writer({}).u8(7).u32(42000).bool(True).str("hello <roc>").done()
    match Wire.reader(encoded).u8() {
        Ok((a, r1)) =>
            match r1.u32() {
                Ok((b, r2)) =>
                    match r2.bool() {
                        Ok((c, r3)) =>
                            match r3.str() {
                                Ok((d, _)) => a == 7 and b == 42000 and c and d == "hello <roc>"
                                Err(_) => False
                            }
                        Err(_) => False
                    }
                Err(_) => False
            }
        Err(_) => False
    }
}

expect {
    encoded = Wire.writer({}).u8(1).done()
    match Wire.reader(encoded).str() {
        Err(WireMismatch({ value: 1, wanted: "str", found: "u8" })) => True
        _ => False
    }
}
