import {
  EditorState,
  EditorView,
  keymap,
  lineNumbers,
  highlightActiveLine,
  highlightActiveLineGutter,
  drawSelection,
  defaultKeymap,
  history,
  historyKeymap,
  syntaxHighlighting,
  HighlightStyle,
  bracketMatching,
  StreamLanguage,
  tags,
} from '/vendor/codemirror-sql.mjs';

const cedarLanguage = StreamLanguage.define({
  token(stream) {
    if (stream.eatSpace()) return null;
    if (stream.match(/^\/\/.*/)) return 'comment';
    if (stream.match(/^"(?:[^"\\]|\\.)*"/)) return 'string';
    if (stream.match(/^(?:permit|forbid|when|unless|in|is|has|like|if|then|else)\b/)) {
      return 'keyword';
    }
    if (stream.match(/^(?:principal|action|resource|context)\b/)) {
      return 'propertyName';
    }
    if (stream.match(/^(?:true|false)\b/)) {
      return 'bool';
    }
    if (stream.match(/^[A-Z][A-Za-z0-9_]*(?=::)/)) {
      return 'typeName';
    }
    if (stream.match(/^-?\d+/)) return 'number';
    if (stream.match(/^(?:==|!=|<=|>=|&&|\|\||::|[!<>.,;()[\]{}])/)) {
      return 'punctuation';
    }
    if (stream.match(/^[A-Za-z_][A-Za-z0-9_]*/)) return 'variableName';
    stream.next();
    return null;
  },
});

const cedarHighlightStyle = HighlightStyle.define([
  { tag: tags.keyword, color: 'light-dark(#cf222e, #ff7b72)', fontWeight: '650' },
  { tag: tags.typeName, color: 'light-dark(#8250df, #d2a8ff)', fontWeight: '650' },
  { tag: tags.propertyName, color: 'light-dark(#0550ae, #79c0ff)', fontWeight: '600' },
  { tag: tags.string, color: 'light-dark(#0a3069, #a5d6ff)' },
  { tag: tags.number, color: 'light-dark(#0550ae, #79c0ff)' },
  { tag: tags.bool, color: 'light-dark(#953800, #ffa657)', fontWeight: '600' },
  { tag: tags.comment, color: 'light-dark(#6e7781, #8b949e)', fontStyle: 'italic' },
  { tag: tags.punctuation, color: 'light-dark(#59636e, #8b949e)' },
  { tag: tags.variableName, color: 'light-dark(#1f2328, #e6edf3)' },
]);

const cedarEditorTheme = EditorView.theme({
  '&': {
    backgroundColor: 'var(--bg)',
    color: 'var(--text)',
    fontSize: '0.8rem',
    fontFamily: 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace',
    borderRadius: '6px',
    border: '1px solid var(--border)',
    overflow: 'hidden',
  },
  '&.cm-focused': {
    outline: '2px solid var(--accent)',
    outlineOffset: '-1px',
  },
  '.cm-scroller': {
    overflow: 'auto',
    lineHeight: '1.48',
    maxHeight: '280px',
    minHeight: '180px',
  },
  '.cm-content': { padding: '0.5rem 0', caretColor: 'var(--accent)' },
  '.cm-line': { padding: '0 0.6rem' },
  '.cm-gutters': {
    backgroundColor: 'var(--surface)',
    color: 'var(--muted)',
    borderRight: '1px solid var(--border)',
    userSelect: 'none',
  },
  '.cm-activeLineGutter': { backgroundColor: 'var(--accent-soft)', color: 'var(--text)' },
  '.cm-activeLine': {
    backgroundColor: 'light-dark(rgba(9, 105, 218, 0.05), rgba(88, 166, 255, 0.08))',
  },
});

/**
 * Air-Gapped Light-DOM Admin Island: `<arrow-policy-editor>`
 * - Reuses vendored CodeMirror 6 (`/vendor/codemirror-sql.mjs`, zero CDN, zero extra bundle).
 * - Live AWS Cedar policy inspection (`GET /api/cedar/policies`), strict schema validation &
 *   12-cell RBAC/RLS/CLS preview (`POST /api/cedar/validate`), atomic save & SSE hot-reload
 *   (`PUT /api/cedar/policies`), and Admin `.csv`/`.parquet` dataset upload (`POST /api/datasets/upload`).
 */
class ArrowPolicyEditor extends HTMLElement {
  #mountEl = null;
  #editorHost = null;
  #view = null;
  #sourceMetaEl = null;
  #statusEl = null;
  #matrixWrapEl = null;
  #saveBtn = null;
  #uploadInput = null;
  #uploadStatusEl = null;
  #loadedOnce = false;
  #writable = false;
  #popoverEl = null;
  #onPopoverToggle = null;

  connectedCallback() {
    if (this.#view) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#buildDom();
    this.#mountEditor('// Opening Admin Studio — loading active Cedar policies…\n');

    this.#popoverEl = this.closest('[popover]');
    if (this.#popoverEl) {
      this.#onPopoverToggle = (ev) => {
        if (ev.newState === 'open' && !this.#loadedOnce) {
          this.#loadPolicies();
        }
      };
      this.#popoverEl.addEventListener('toggle', this.#onPopoverToggle);
    }
  }

  #buildDom() {
    this.#mountEl.replaceChildren();

    const wrap = document.createElement('div');
    wrap.className = 'policy-island-shell';

    // Top bar: source info + actions
    const bar = document.createElement('div');
    bar.className = 'policy-toolbar';

    this.#sourceMetaEl = document.createElement('span');
    this.#sourceMetaEl.className = 'sql-schema-badge';
    this.#sourceMetaEl.textContent = 'Strict Cedar 4.15 Schema Validation';

    const btnRow = document.createElement('div');
    btnRow.className = 'sql-island-tools';

    const reloadBtn = document.createElement('button');
    reloadBtn.type = 'button';
    reloadBtn.id = 'cedar-load-btn';
    reloadBtn.className = 'filter-btn';
    reloadBtn.textContent = 'Reload';
    reloadBtn.addEventListener('click', () => this.#loadPolicies());

    const validateBtn = document.createElement('button');
    validateBtn.type = 'button';
    validateBtn.id = 'cedar-validate-btn';
    validateBtn.className = 'sql-explain-btn';
    validateBtn.textContent = 'Validate & Preview';
    validateBtn.addEventListener('click', () => this.#validatePolicies());

    this.#saveBtn = document.createElement('button');
    this.#saveBtn.type = 'button';
    this.#saveBtn.id = 'cedar-apply-btn';
    this.#saveBtn.className = 'sql-run-btn';
    this.#saveBtn.textContent = 'Save & Hot-Reload';
    this.#saveBtn.addEventListener('click', () => this.#applyPolicies());

    btnRow.append(reloadBtn, validateBtn, this.#saveBtn);
    bar.append(this.#sourceMetaEl, btnRow);

    this.#editorHost = document.createElement('div');
    this.#editorHost.className = 'policy-cm-host';

    this.#statusEl = document.createElement('div');
    this.#statusEl.className = 'policy-status-banner';
    this.#statusEl.setAttribute('role', 'status');
    this.#statusEl.setAttribute('aria-live', 'polite');
    this.#statusEl.hidden = true;

    this.#matrixWrapEl = document.createElement('div');
    this.#matrixWrapEl.className = 'policy-matrix-wrap';
    this.#matrixWrapEl.hidden = true;

    // Admin Dataset Upload section
    const uploadSec = document.createElement('div');
    uploadSec.className = 'dataset-upload-section';

    const uploadLabel = document.createElement('div');
    uploadLabel.className = 'ops-popover-label';
    uploadLabel.textContent = 'Upload Dataset into DATA_DIR (.csv / .parquet)';

    const uploadBar = document.createElement('div');
    uploadBar.className = 'dataset-upload-bar';

    this.#uploadInput = document.createElement('input');
    this.#uploadInput.type = 'file';
    this.#uploadInput.id = 'admin-dataset-file';
    this.#uploadInput.accept = '.csv,.parquet';
    this.#uploadInput.className = 'dataset-file-input';
    this.#uploadInput.setAttribute('aria-label', 'Select CSV or Parquet dataset file');

    const uploadBtn = document.createElement('button');
    uploadBtn.type = 'button';
    uploadBtn.id = 'admin-dataset-upload-btn';
    uploadBtn.className = 'filter-btn';
    uploadBtn.textContent = 'Upload Dataset';
    uploadBtn.addEventListener('click', () => this.#uploadDataset());

    uploadBar.append(this.#uploadInput, uploadBtn);

    this.#uploadStatusEl = document.createElement('div');
    this.#uploadStatusEl.className = 'sql-schema-badge';
    this.#uploadStatusEl.setAttribute('role', 'status');
    this.#uploadStatusEl.setAttribute('aria-live', 'polite');

    uploadSec.append(uploadLabel, uploadBar, this.#uploadStatusEl);

    wrap.append(bar, this.#editorHost, this.#statusEl, this.#matrixWrapEl, uploadSec);
    this.#mountEl.append(wrap);
  }

  #mountEditor(initialDoc) {
    const state = EditorState.create({
      doc: initialDoc,
      extensions: [
        lineNumbers(),
        highlightActiveLineGutter(),
        highlightActiveLine(),
        drawSelection(),
        EditorView.lineWrapping,
        history(),
        bracketMatching(),
        cedarLanguage,
        syntaxHighlighting(cedarHighlightStyle),
        cedarEditorTheme,
        keymap.of([...defaultKeymap, ...historyKeymap]),
        EditorView.contentAttributes.of({
          'aria-label': 'AWS Cedar policy source editor',
          spellcheck: 'false',
        }),
      ],
    });
    this.#view = new EditorView({ state, parent: this.#editorHost });
  }

  #setDoc(text) {
    if (!this.#view) return;
    const curr = this.#view.state.doc.toString();
    if (curr !== text) {
      this.#view.dispatch({ changes: { from: 0, to: curr.length, insert: text } });
    }
  }

  #setStatus(kind, message) {
    if (!this.#statusEl) return;
    this.#statusEl.hidden = false;
    this.#statusEl.className = `policy-status-banner ${kind}`;
    this.#statusEl.textContent = message;
  }

  async #loadPolicies() {
    try {
      const res = await fetch('/api/cedar/policies?role=admin');
      if (!res.ok) {
        this.#setStatus('error', `Failed to load policies (HTTP ${res.status})`);
        return;
      }
      const data = await res.json();
      this.#loadedOnce = true;
      this.#writable = Boolean(data.writable);
      this.#setDoc(String(data.policy_text || ''));
      if (this.#sourceMetaEl) {
        const mode = this.#writable ? 'Writable · Live Hot-Reload' : 'Read-Only (Embedded)';
        this.#sourceMetaEl.textContent = `${data.source} · ${data.policy_count} policies · ${mode}`;
      }
      if (this.#saveBtn) {
        this.#saveBtn.disabled = !this.#writable;
        this.#saveBtn.title = this.#writable
          ? 'Strictly validate, atomically write CEDAR_POLICY_FILE, and fan out SSE /sync-caps'
          : 'Set CEDAR_POLICY_FILE at startup to enable live disk saves';
      }
      this.#setStatus('info', `Loaded ${data.policy_count} active Cedar policies from ${data.source}.`);
    } catch (err) {
      this.#setStatus('error', `Load error: ${err?.message || err}`);
    }
  }

  async #validatePolicies() {
    if (!this.#view) return;
    const policy = this.#view.state.doc.toString();
    try {
      const res = await fetch('/api/cedar/validate?role=admin', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ policy }),
      });
      const data = await res.json();
      if (!res.ok || !data.valid) {
        this.#setStatus('error', data.error || `Validation failed (HTTP ${res.status})`);
        if (this.#matrixWrapEl) this.#matrixWrapEl.hidden = true;
        return;
      }
      this.#setStatus(
        'ok',
        `Valid against strict Cedar schema (${data.policy_count} policies). Preview matrix below:`,
      );
      this.#renderMatrix(Array.isArray(data.preview) ? data.preview : []);
    } catch (err) {
      this.#setStatus('error', `Validation error: ${err?.message || err}`);
    }
  }

  async #applyPolicies() {
    if (!this.#view) return;
    const policy = this.#view.state.doc.toString();
    try {
      const res = await fetch('/api/cedar/policies?role=admin', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ policy }),
      });
      const data = await res.json();
      if (!res.ok || !data.applied) {
        this.#setStatus('error', data.error || `Save failed (HTTP ${res.status})`);
        return;
      }
      this.#setStatus(
        'ok',
        `Saved & hot-reloaded ${data.policy_count} policies (reload #${data.reload_count}, ${data.notified_sessions} active tab(s) synced).`,
      );
      if (this.#sourceMetaEl) {
        this.#sourceMetaEl.textContent = `${data.source} · ${data.policy_count} policies · Writable · Live Hot-Reload`;
      }
    } catch (err) {
      this.#setStatus('error', `Apply error: ${err?.message || err}`);
    }
  }

  #renderMatrix(rows) {
    if (!this.#matrixWrapEl) return;
    this.#matrixWrapEl.replaceChildren();
    if (rows.length === 0) {
      this.#matrixWrapEl.hidden = true;
      return;
    }

    const tbl = document.createElement('table');
    tbl.className = 'policy-matrix-table';

    const thead = document.createElement('thead');
    const htr = document.createElement('tr');
    for (const col of ['Role', 'Dataset', 'Query', 'Export', 'Live', 'SQL', 'RLS', 'CLS Hidden']) {
      const th = document.createElement('th');
      th.scope = 'col';
      th.textContent = col;
      htr.append(th);
    }
    thead.append(htr);

    const tbody = document.createElement('tbody');
    for (const r of rows) {
      const tr = document.createElement('tr');
      const cells = [
        r.role,
        r.dataset,
        r.can_query ? '✓' : '✕',
        r.can_export ? '✓' : '✕',
        r.can_live_tape ? '✓' : '✕',
        r.can_sql_query ? '✓' : '✕',
        String(r.rls_predicate_count ?? 0),
        Array.isArray(r.denied_columns) && r.denied_columns.length > 0
          ? r.denied_columns.join(', ')
          : '—',
      ];
      for (const val of cells) {
        const td = document.createElement('td');
        td.textContent = val;
        tr.append(td);
      }
      tbody.append(tr);
    }
    tbl.append(thead, tbody);
    this.#matrixWrapEl.append(tbl);
    this.#matrixWrapEl.hidden = false;
  }

  async #uploadDataset() {
    const file = this.#uploadInput?.files?.[0];
    if (!file) {
      if (this.#uploadStatusEl) this.#uploadStatusEl.textContent = 'Select a .csv or .parquet file first.';
      return;
    }
    if (this.#uploadStatusEl) this.#uploadStatusEl.textContent = `Uploading ${file.name}…`;
    try {
      const buf = await file.arrayBuffer();
      const res = await fetch(
        `/api/datasets/upload?name=${encodeURIComponent(file.name)}&role=admin`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/octet-stream' },
          body: buf,
        },
      );
      const data = await res.json();
      if (!res.ok) {
        if (this.#uploadStatusEl) {
          this.#uploadStatusEl.textContent = `Upload rejected: ${data.error || `HTTP ${res.status}`}`;
        }
        return;
      }
      if (this.#uploadStatusEl) {
        this.#uploadStatusEl.textContent =
          `Uploaded ${data.dataset} (SQL table: ${data.alias}, ${data.row_count.toLocaleString()} rows, columns: ${(data.columns || []).join(', ')})`;
      }
      if (this.#uploadInput) this.#uploadInput.value = '';
    } catch (err) {
      if (this.#uploadStatusEl) {
        this.#uploadStatusEl.textContent = `Upload error: ${err?.message || err}`;
      }
    }
  }

  disconnectedCallback() {
    if (this.#popoverEl && this.#onPopoverToggle) {
      this.#popoverEl.removeEventListener('toggle', this.#onPopoverToggle);
    }
    this.#popoverEl = null;
    this.#onPopoverToggle = null;
    this.#view?.destroy();
    this.#view = null;
    this.#loadedOnce = false;
  }
}

if (!customElements.get('arrow-policy-editor')) {
  customElements.define('arrow-policy-editor', ArrowPolicyEditor);
}
