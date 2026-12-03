# Pure Roc Domain module for the Cedar-gated (`Action::"SqlQuery"`) Read-Only DataFusion SQL Workbench.
# Provides curated analytical presets across `equities`, `accounts`, `trades`, and `venues`,
# plus safe JSON filter encoding for `__sql__` Flight/DataFusion tickets.

SqlWorkbench :: {}.{
    Preset : [
        VenueVwap,
        TopSymbols,
        AccountCurrencies,
        PreferredEquities,
        SchemaCatalog,
        AuditSummary,
        Custom,
    ]

    SavedQuery : {
        name : Str,
        sql : Str,
    }

    State : {
        preset : Preset,
        sql : Str,
        explain : Bool,
        history : List(Str),
        saved_queries : List(SavedQuery),
        storage_seq : U64,
    }

    source_file : Str
    source_file = "__sql__"

    row_id_col : Str
    row_id_col = "id"

    # Empty JSON object tells `<arrow-grid>` to auto-generate typed AG Grid columns
    # directly from the arbitrary Arrow IPC `0x00 Schema` returned by DataFusion SQL!
    col_config_json : Str
    col_config_json = "{}"

    kpi_spec : { price_col : Str, value_col : Str, value_label : Str, price_label : Str }
    kpi_spec = {
        price_col: "",
        value_col: "",
        value_label: "SQL Rows",
        price_label: "",
    }

    chart_spec : State -> { title : Str, group_by : Str, value_col : Str, value_label : Str, filter_key : Str, active_value : Str }
    chart_spec = |st| match st.preset {
        VenueVwap => {
            title: "SQL Result · Trades by Venue",
            group_by: "venue_name",
            value_col: "trades",
            value_label: "Trades",
            filter_key: "",
            active_value: "",
        }
        TopSymbols => {
            title: "SQL Result · Top Symbols",
            group_by: "symbol",
            value_col: "trades",
            value_label: "Trades",
            filter_key: "",
            active_value: "",
        }
        AccountCurrencies => {
            title: "SQL Result · Accounts by Currency",
            group_by: "currency_code",
            value_col: "accounts",
            value_label: "Accounts",
            filter_key: "",
            active_value: "",
        }
        PreferredEquities => {
            title: "SQL Result · Preferred Equities",
            group_by: "instrument_id",
            value_col: "shares_outstanding",
            value_label: "Shares",
            filter_key: "",
            active_value: "",
        }
        SchemaCatalog => {
            title: "SQL Result · Columns by Table",
            group_by: "table_name",
            value_col: "",
            value_label: "Columns",
            filter_key: "",
            active_value: "",
        }
        AuditSummary => {
            title: "SQL Result · Cedar Decisions by Action",
            group_by: "action",
            value_col: "decisions",
            value_label: "Decisions",
            filter_key: "",
            active_value: "",
        }
        Custom => {
            title: "SQL Result Distribution (Auto)",
            group_by: "__auto__",
            value_col: "__auto__",
            value_label: "Value",
            filter_key: "",
            active_value: "",
        }
    }

    preset_sql : Preset -> Str
    preset_sql = |p| match p {
        VenueVwap => "SELECT v.venue_name, v.region, v.mic_code, COUNT(*) AS trades, SUM(t.quantity) AS volume, ROUND(SUM(t.price * t.quantity) / SUM(t.quantity), 2) AS vwap FROM trades t JOIN venues v ON t.venue = v.venue GROUP BY v.venue_name, v.region, v.mic_code ORDER BY trades DESC"
        TopSymbols => "SELECT symbol, side, COUNT(*) AS trades, SUM(quantity) AS total_qty, ROUND(AVG(price), 2) AS avg_price FROM trades GROUP BY symbol, side ORDER BY trades DESC LIMIT 20"
        AccountCurrencies => "SELECT currency_code, account_type, COUNT(*) AS accounts FROM accounts GROUP BY currency_code, account_type ORDER BY accounts DESC"
        PreferredEquities => "SELECT instrument_id, share_class, voting_rights, par_value, shares_outstanding FROM equities WHERE share_class = 'PREFERRED' ORDER BY shares_outstanding DESC"
        SchemaCatalog => "SELECT table_name, column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema = 'public' ORDER BY table_name, ordinal_position"
        AuditSummary => "SELECT role, action, dataset, decision, COUNT(*) AS decisions, ROUND(AVG(latency_us), 1) AS avg_us FROM audit_events GROUP BY role, action, dataset, decision ORDER BY decisions DESC"
        Custom => "SELECT v.venue_name, COUNT(*) AS trades FROM trades t JOIN venues v ON t.venue = v.venue GROUP BY v.venue_name ORDER BY trades DESC"
    }

    default_state : State
    default_state = {
        preset: VenueVwap,
        sql: preset_sql(VenueVwap),
        explain: False,
        history: [],
        saved_queries: [],
        storage_seq: 0,
    }

    effective_sql : State -> Str
    effective_sql = |st|
        if st.explain {
            trimmed = st.sql.trim()
            if trimmed.starts_with("EXPLAIN ") or trimmed.starts_with("explain ") {
                trimmed
            } else {
                "EXPLAIN ${trimmed}"
            }
        } else {
            st.sql
        }

    push_history : List(Str), Str -> List(Str)
    push_history = |prev, query| {
        cleaned = query.trim()
        if cleaned.is_empty() {
            prev
        } else {
            var $next = [cleaned]
            for item in prev {
                if item != cleaned and $next.len() < 5 {
                    $next = $next.append(item)
                }
            }
            $next
        }
    }

    history_label : Str -> Str
    history_label = |sql| {
        single = sql.trim().replace_each("\n", " ").replace_each("\r", " ")
        bytes = single.to_utf8()
        if bytes.len() <= 38 {
            single
        } else {
            prefix = bytes.sublist({ start: 0, len: 35 })
            match Str.from_utf8(prefix) {
                Ok(s) => "${s}…"
                Err(_) => "SQL query"
            }
        }
    }

    sanitize_name : Str, Str -> Str
    sanitize_name = |raw_name, fallback_sql| {
        cleaned = raw_name.trim().replace_each("\n", " ").replace_each("\r", " ").replace_each("\t", " ")
        if cleaned.is_empty() {
            history_label(fallback_sql)
        } else {
            bytes = cleaned.to_utf8()
            if bytes.len() <= 40 {
                cleaned
            } else {
                prefix = bytes.sublist({ start: 0, len: 40 })
                match Str.from_utf8(prefix) {
                    Ok(s) => s.trim()
                    Err(_) => history_label(fallback_sql)
                }
            }
        }
    }

    save_query : List(SavedQuery), Str, Str -> List(SavedQuery)
    save_query = |prev, raw_name, raw_sql| {
        cleaned_sql = raw_sql.trim()
        if cleaned_sql.is_empty() {
            prev
        } else {
            name = sanitize_name(raw_name, cleaned_sql)
            var $next = [{ name, sql: cleaned_sql }]
            for item in prev {
                if item.name != name and $next.len() < 12 {
                    $next = $next.append(item)
                }
            }
            $next
        }
    }

    delete_saved_query : List(SavedQuery), U64 -> List(SavedQuery)
    delete_saved_query = |prev, target_idx| {
        var $next = []
        var $i = 0.U64
        for item in prev {
            if $i != target_idx {
                $next = $next.append(item)
            }
            $i = $i + 1
        }
        $next
    }

    rec_sep : Str
    rec_sep = Str.from_utf8_lossy([30.U8])

    unit_sep : Str
    unit_sep = Str.from_utf8_lossy([31.U8])

    parse_hydrated_history : Str -> List(Str)
    parse_hydrated_history = |raw| {
        if raw.is_empty() {
            []
        } else {
            var $out = []
            for entry in raw.split_on(rec_sep) {
                cleaned = entry.trim()
                if !cleaned.is_empty() and $out.len() < 5 {
                    var $seen = False
                    for existing in $out {
                        if existing == cleaned {
                            $seen = True
                        }
                    }
                    if !$seen {
                        $out = $out.append(cleaned)
                    }
                }
            }
            $out
        }
    }

    parse_hydrated_saved : Str -> List(SavedQuery)
    parse_hydrated_saved = |raw| {
        if raw.is_empty() {
            []
        } else {
            var $out = []
            for entry in raw.split_on(rec_sep) {
                if !entry.is_empty() and $out.len() < 12 {
                    parts = entry.split_on(unit_sep)
                    match (parts.get(0), parts.get(1)) {
                        (Ok(raw_name), Ok(raw_sql)) => {
                            cleaned_sql = raw_sql.trim()
                            if !cleaned_sql.is_empty() {
                                name = sanitize_name(raw_name, cleaned_sql)
                                var $seen = False
                                for existing in $out {
                                    if existing.name == name {
                                        $seen = True
                                    }
                                }
                                if !$seen {
                                    $out = $out.append({ name, sql: cleaned_sql })
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            $out
        }
    }

    encode_history_json : List(Str) -> Str
    encode_history_json = |items| {
        encoded = items.map(|s| "\"${json_escape(s)}\"")
        "[${Str.join_with(encoded, ",")}]"
    }

    encode_saved_json : List(SavedQuery) -> Str
    encode_saved_json = |items| {
        encoded = items.map(|q| "{\"name\":\"${json_escape(q.name)}\",\"sql\":\"${json_escape(q.sql)}\"}")
        "[${Str.join_with(encoded, ",")}]"
    }

    parse_preset : Str -> Try(Preset, [UnknownFilter(Str)])
    parse_preset = |raw| match raw.trim() {
        "venue_vwap" => Ok(VenueVwap)
        "top_symbols" => Ok(TopSymbols)
        "account_currencies" => Ok(AccountCurrencies)
        "preferred_equities" => Ok(PreferredEquities)
        "schema_catalog" => Ok(SchemaCatalog)
        "audit_summary" => Ok(AuditSummary)
        other => Err(UnknownFilter(other))
    }

    preset_to_str : Preset -> Str
    preset_to_str = |p| match p {
        VenueVwap => "venue_vwap"
        TopSymbols => "top_symbols"
        AccountCurrencies => "account_currencies"
        PreferredEquities => "preferred_equities"
        SchemaCatalog => "schema_catalog"
        AuditSummary => "audit_summary"
        Custom => "custom"
    }

    preset_label : Preset -> Str
    preset_label = |p| match p {
        VenueVwap => "Venue VWAP Join"
        TopSymbols => "Top Symbols"
        AccountCurrencies => "Accounts by Currency"
        PreferredEquities => "Preferred Equities"
        SchemaCatalog => "Schema Catalog"
        AuditSummary => "Cedar Audit Log"
        Custom => "Custom SQL"
    }

    json_escape : Str -> Str
    json_escape = |s| {
        bytes = s.to_utf8()
        var $out = []
        for b in bytes {
            if b == 92 {
                # '\\'
                $out = $out.append(92).append(92)
            } else if b == 34 {
                # '"'
                $out = $out.append(92).append(34)
            } else if b == 10 {
                # '\n'
                $out = $out.append(92).append(110)
            } else if b == 13 {
                # '\r'
                $out = $out.append(92).append(114)
            } else if b == 9 {
                # '\t'
                $out = $out.append(92).append(116)
            } else {
                $out = $out.append(b)
            }
        }
        match Str.from_utf8($out) {
            Ok(escaped) => escaped
            Err(_) => ""
        }
    }

    encode_sql_filter : Str -> Str
    encode_sql_filter = |sql| "{\"sql\":\"${json_escape(sql)}\"}"

    curl_command : Str, Str, Str -> Str
    curl_command = |base_url, role_str, sql| {
        payload = encode_sql_filter(sql).replace_each("'", "'\\''")
        "curl -sS -X POST '${base_url}/api/query?format=json&role=${role_str}' -H 'Content-Type: application/json' -d '${payload}'"
    }

    summary : State -> Str
    summary = |st|
        if st.explain {
            "SQL Workbench · EXPLAIN (${preset_label(st.preset)})"
        } else {
            "SQL Workbench · ${preset_label(st.preset)}"
        }
}

expect SqlWorkbench.parse_preset("venue_vwap") == Ok(VenueVwap)
expect SqlWorkbench.parse_preset("schema_catalog") == Ok(SchemaCatalog)
expect SqlWorkbench.parse_preset("audit_summary") == Ok(AuditSummary)
expect SqlWorkbench.parse_preset("top_symbols") == Ok(TopSymbols)
expect SqlWorkbench.parse_preset("bad") == Err(UnknownFilter("bad"))
expect SqlWorkbench.encode_sql_filter("SELECT \"a\"\nFROM equities") == "{\"sql\":\"SELECT \\\"a\\\"\\nFROM equities\"}"
expect SqlWorkbench.curl_command("http://127.0.0.1:3000", "admin", "SELECT * FROM equities WHERE share_class = 'COMMON'").contains("/api/query?format=json&role=admin")
expect SqlWorkbench.curl_command("http://127.0.0.1:3000", "admin", "SELECT 'x'").contains("'\\''x'\\''")
expect SqlWorkbench.default_state.preset == VenueVwap
expect SqlWorkbench.effective_sql({ ..SqlWorkbench.default_state, sql: "SELECT 1", explain: True }) == "EXPLAIN SELECT 1"
expect SqlWorkbench.effective_sql({ ..SqlWorkbench.default_state, sql: "EXPLAIN SELECT 1", explain: True }) == "EXPLAIN SELECT 1"
expect SqlWorkbench.push_history(["SELECT 1", "SELECT 2"], "SELECT 2") == ["SELECT 2", "SELECT 1"]
expect SqlWorkbench.push_history(["q1", "q2", "q3", "q4", "q5"], "q6").len() == 5
expect SqlWorkbench.chart_spec(SqlWorkbench.default_state).group_by == "venue_name"
expect SqlWorkbench.chart_spec({ ..SqlWorkbench.default_state, preset: Custom }).group_by == "__auto__"
expect SqlWorkbench.save_query([], "Top Venues", "SELECT * FROM venues").len() == 1
expect SqlWorkbench.save_query([{ name: "Top Venues", sql: "SELECT 1" }], "Top Venues", "SELECT 2") == [{ name: "Top Venues", sql: "SELECT 2" }]
expect SqlWorkbench.delete_saved_query([{ name: "A", sql: "SELECT 1" }, { name: "B", sql: "SELECT 2" }], 0) == [{ name: "B", sql: "SELECT 2" }]
expect SqlWorkbench.encode_history_json(["SELECT 1", "SELECT \"a\""]) == "[\"SELECT 1\",\"SELECT \\\"a\\\"\"]"
expect SqlWorkbench.encode_saved_json([{ name: "My Q", sql: "SELECT 1" }]) == "[{\"name\":\"My Q\",\"sql\":\"SELECT 1\"}]"
expect SqlWorkbench.parse_hydrated_history("SELECT 1${SqlWorkbench.rec_sep}SELECT 2${SqlWorkbench.rec_sep}SELECT 1") == ["SELECT 1", "SELECT 2"]
expect SqlWorkbench.parse_hydrated_saved("Alpha${SqlWorkbench.unit_sep}SELECT 1${SqlWorkbench.rec_sep}Beta${SqlWorkbench.unit_sep}SELECT 2") == [{ name: "Alpha", sql: "SELECT 1" }, { name: "Beta", sql: "SELECT 2" }]
