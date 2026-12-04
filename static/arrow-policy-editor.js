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
 * - Three Governance Studio tabs:
 *   1. Cedar Policy & Datasets: `GET /api/cedar/policies`, strict schema validation + preview
 *      (`POST /api/cedar/validate`), atomic save & SSE hot-reload (`PUT /api/cedar/policies`),
 *      and `.csv`/`.parquet` upload (`POST /api/datasets/upload`, with Flight DoAction parity).
 *   2. Compliance Matrix: live RBAC × RLS × CLS matrix (`GET /api/cedar/matrix`).
 *   3. Live Audit Trail: live Cedar decisions (`GET /audit/recent`) + SIEM JSONL export.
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
  #activeTab = 'policy';
  #tabButtons = new Map();
  #tabPanels = new Map();
  #liveMatrixData = null;
  #liveMatrixRoleFilter = 'all';
  #liveMatrixMetaEl = null;
  #liveMatrixTableWrap = null;
  #auditData = null;
  #auditDecisionFilter = 'all';
  #auditStatsEl = null;
  #auditTableWrap = null;

  connectedCallback() {
    if (this.#view) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#buildDom();
    this.#mountEditor('// Opening Admin Studio — loading active Cedar policies…\n');

    this.#popoverEl = this.closest('[popover]');
    if (this.#popoverEl) {
      this.#onPopoverToggle = (ev) => {
        if (ev.newState === 'open') {
          if (!this.#loadedOnce) this.#loadPolicies();
          if (this.#activeTab === 'matrix') this.#loadLiveMatrix();
          if (this.#activeTab === 'audit') this.#loadAuditTrail();
        }
      };
      this.#popoverEl.addEventListener('toggle', this.#onPopoverToggle);
    }
  }

  #buildDom() {
    this.#mountEl.replaceChildren();
    this.#tabButtons.clear();
    this.#tabPanels.clear();

    const wrap = document.createElement('div');
    wrap.className = 'policy-island-shell';

    // Studio Tab Bar
    const tabBar = document.createElement('div');
    tabBar.className = 'studio-tab-bar';
    tabBar.setAttribute('role', 'tablist');
    tabBar.setAttribute('aria-label', 'Admin Governance Studio sections');

    const tabs = [
      { id: 'policy', btnId: 'studio-tab-policy', label: 'Policy & Datasets' },
      { id: 'matrix', btnId: 'studio-tab-matrix', label: 'Compliance Matrix' },
      { id: 'audit', btnId: 'studio-tab-audit', label: 'Live Audit Trail' },
    ];
    for (const t of tabs) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.id = t.btnId;
      btn.className = t.id === 'policy' ? 'filter-btn active' : 'filter-btn';
      btn.setAttribute('role', 'tab');
      btn.setAttribute('aria-selected', t.id === 'policy' ? 'true' : 'false');
      btn.setAttribute('aria-controls', `studio-panel-${t.id}`);
      btn.textContent = t.label;
      btn.addEventListener('click', () => this.#selectTab(t.id));
      this.#tabButtons.set(t.id, btn);
      tabBar.append(btn);
    }

    // --- Tab 1: Policy & Datasets ---
    const policyPanel = document.createElement('div');
    policyPanel.id = 'studio-panel-policy';
    policyPanel.className = 'studio-panel';
    policyPanel.setAttribute('role', 'tabpanel');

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
    policyPanel.append(bar, this.#editorHost, this.#statusEl, this.#matrixWrapEl, uploadSec);
    this.#tabPanels.set('policy', policyPanel);

    // --- Tab 2: Live Compliance Matrix ---
    const matrixPanel = document.createElement('div');
    matrixPanel.id = 'studio-panel-matrix';
    matrixPanel.className = 'studio-panel';
    matrixPanel.setAttribute('role', 'tabpanel');
    matrixPanel.hidden = true;

    const matrixBar = document.createElement('div');
    matrixBar.className = 'policy-toolbar';

    this.#liveMatrixMetaEl = document.createElement('span');
    this.#liveMatrixMetaEl.className = 'sql-schema-badge';
    this.#liveMatrixMetaEl.textContent = 'Live RBAC × RLS × CLS Compliance Matrix';

    const matrixControls = document.createElement('div');
    matrixControls.className = 'sql-island-tools';

    const roleSelect = document.createElement('select');
    roleSelect.id = 'studio-matrix-role-filter';
    roleSelect.className = 'studio-select';
    roleSelect.setAttribute('aria-label', 'Filter compliance matrix by role');
    for (const [val, label] of [
      ['all', 'All roles'],
      ['admin', 'admin'],
      ['emea_desk', 'emea_desk'],
      ['iex_trader', 'iex_trader'],
    ]) {
      const opt = document.createElement('option');
      opt.value = val;
      opt.textContent = label;
      roleSelect.append(opt);
    }
    roleSelect.addEventListener('change', () => {
      this.#liveMatrixRoleFilter = roleSelect.value;
      this.#renderLiveMatrix();
    });

    const matrixRefreshBtn = document.createElement('button');
    matrixRefreshBtn.type = 'button';
    matrixRefreshBtn.id = 'studio-matrix-refresh-btn';
    matrixRefreshBtn.className = 'filter-btn';
    matrixRefreshBtn.textContent = 'Refresh';
    matrixRefreshBtn.addEventListener('click', () => this.#loadLiveMatrix());

    matrixControls.append(roleSelect, matrixRefreshBtn);
    matrixBar.append(this.#liveMatrixMetaEl, matrixControls);

    this.#liveMatrixTableWrap = document.createElement('div');
    this.#liveMatrixTableWrap.className = 'policy-matrix-wrap studio-scroll-table';
    matrixPanel.append(matrixBar, this.#liveMatrixTableWrap);
    this.#tabPanels.set('matrix', matrixPanel);

    // --- Tab 3: Live Audit Trail ---
    const auditPanel = document.createElement('div');
    auditPanel.id = 'studio-panel-audit';
    auditPanel.className = 'studio-panel';
    auditPanel.setAttribute('role', 'tabpanel');
    auditPanel.hidden = true;

    const auditBar = document.createElement('div');
    auditBar.className = 'policy-toolbar';

    this.#auditStatsEl = document.createElement('div');
    this.#auditStatsEl.className = 'studio-audit-stats';

    const auditControls = document.createElement('div');
    auditControls.className = 'sql-island-tools';

    const decSelect = document.createElement('select');
    decSelect.id = 'studio-audit-decision-filter';
    decSelect.className = 'studio-select';
    decSelect.setAttribute('aria-label', 'Filter audit events by decision');
    for (const [val, label] of [
      ['all', 'All decisions'],
      ['allow', 'allow'],
      ['allow_rls', 'allow_rls'],
      ['deny', 'deny'],
    ]) {
      const opt = document.createElement('option');
      opt.value = val;
      opt.textContent = label;
      decSelect.append(opt);
    }
    decSelect.addEventListener('change', () => {
      this.#auditDecisionFilter = decSelect.value;
      this.#renderAuditTrail();
    });

    const auditRefreshBtn = document.createElement('button');
    auditRefreshBtn.type = 'button';
    auditRefreshBtn.id = 'studio-audit-refresh-btn';
    auditRefreshBtn.className = 'filter-btn';
    auditRefreshBtn.textContent = 'Refresh';
    auditRefreshBtn.addEventListener('click', () => this.#loadAuditTrail());

    const siemLink = document.createElement('a');
    siemLink.id = 'studio-audit-jsonl-link';
    siemLink.className = 'filter-btn';
    siemLink.href = '/audit/recent?limit=1000&format=jsonl&role=admin';
    siemLink.download = 'cedar-audit.jsonl';
    siemLink.textContent = 'SIEM JSONL';

    auditControls.append(decSelect, auditRefreshBtn, siemLink);
    auditBar.append(this.#auditStatsEl, auditControls);

    this.#auditTableWrap = document.createElement('div');
    this.#auditTableWrap.className = 'policy-matrix-wrap studio-scroll-table';
    auditPanel.append(auditBar, this.#auditTableWrap);
    this.#tabPanels.set('audit', auditPanel);

    wrap.append(tabBar, policyPanel, matrixPanel, auditPanel);
    this.#mountEl.append(wrap);
  }

  #selectTab(tabId) {
    this.#activeTab = tabId;
    for (const [id, btn] of this.#tabButtons) {
      const active = id === tabId;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-selected', active ? 'true' : 'false');
    }
    for (const [id, panel] of this.#tabPanels) {
      panel.hidden = id !== tabId;
    }
    if (tabId === 'matrix') this.#loadLiveMatrix();
    if (tabId === 'audit') this.#loadAuditTrail();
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
        const flightNote = data.flight_synced ? ' · Flight synced ✓' : '';
        this.#uploadStatusEl.textContent =
          `Uploaded ${data.dataset} (SQL table: ${data.alias}, ${data.row_count.toLocaleString()} rows, columns: ${(data.columns || []).join(', ')})${flightNote}`;
      }
      if (this.#uploadInput) this.#uploadInput.value = '';
    } catch (err) {
      if (this.#uploadStatusEl) {
        this.#uploadStatusEl.textContent = `Upload error: ${err?.message || err}`;
      }
    }
  }

  async #loadLiveMatrix() {
    if (!this.#liveMatrixTableWrap) return;
    try {
      const res = await fetch('/api/cedar/matrix?role=admin');
      if (!res.ok) {
        this.#liveMatrixTableWrap.textContent = `Failed to load matrix (HTTP ${res.status})`;
        return;
      }
      this.#liveMatrixData = await res.json();
      if (this.#liveMatrixMetaEl) {
        const dsCount = Array.isArray(this.#liveMatrixData.datasets)
          ? this.#liveMatrixData.datasets.length
          : 0;
        this.#liveMatrixMetaEl.textContent = `${this.#liveMatrixData.source} · ${this.#liveMatrixData.policy_count} policies · ${dsCount} discovered datasets`;
      }
      this.#renderLiveMatrix();
    } catch (err) {
      this.#liveMatrixTableWrap.textContent = `Matrix error: ${err?.message || err}`;
    }
  }

  #renderLiveMatrix() {
    if (!this.#liveMatrixTableWrap) return;
    this.#liveMatrixTableWrap.replaceChildren();
    const rows = Array.isArray(this.#liveMatrixData?.matrix) ? this.#liveMatrixData.matrix : [];
    const filtered =
      this.#liveMatrixRoleFilter === 'all'
        ? rows
        : rows.filter((r) => r.role === this.#liveMatrixRoleFilter);

    if (filtered.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'sql-schema-badge';
      empty.style.padding = '0.6rem';
      empty.textContent = 'No matrix entries match the active role filter.';
      this.#liveMatrixTableWrap.append(empty);
      return;
    }

    const tbl = document.createElement('table');
    tbl.className = 'policy-matrix-table';
    tbl.id = 'studio-live-matrix-table';

    const thead = document.createElement('thead');
    const htr = document.createElement('tr');
    for (const col of ['Role', 'Dataset', 'Query', 'Export', 'Live', 'SQL', 'RLS Predicates', 'CLS Hidden']) {
      const th = document.createElement('th');
      th.scope = 'col';
      th.textContent = col;
      htr.append(th);
    }
    thead.append(htr);

    const tbody = document.createElement('tbody');
    for (const r of filtered) {
      const tr = document.createElement('tr');
      const rlsList = Array.isArray(r.rls_predicates) && r.rls_predicates.length > 0
        ? r.rls_predicates.map((p) => `${p.col} ${p.op} ${p.val}`).join(' AND ')
        : '—';
      const clsList = Array.isArray(r.denied_columns) && r.denied_columns.length > 0
        ? r.denied_columns.join(', ')
        : '—';
      const cells = [
        r.role,
        r.dataset,
        r.can_query ? '✓' : '✕',
        r.can_export ? '✓' : '✕',
        r.can_live_tape ? '✓' : '✕',
        r.can_sql_query ? '✓' : '✕',
        rlsList,
        clsList,
      ];
      for (const val of cells) {
        const td = document.createElement('td');
        td.textContent = val;
        tr.append(td);
      }
      tbody.append(tr);
    }
    tbl.append(thead, tbody);
    this.#liveMatrixTableWrap.append(tbl);
  }

  async #loadAuditTrail() {
    if (!this.#auditTableWrap) return;
    try {
      const res = await fetch('/audit/recent?limit=100&role=admin');
      if (!res.ok) {
        this.#auditTableWrap.textContent = `Failed to load audit trail (HTTP ${res.status})`;
        return;
      }
      this.#auditData = await res.json();
      this.#renderAuditTrail();
    } catch (err) {
      this.#auditTableWrap.textContent = `Audit error: ${err?.message || err}`;
    }
  }

  #renderAuditTrail() {
    if (!this.#auditTableWrap) return;
    if (this.#auditStatsEl) {
      this.#auditStatsEl.replaceChildren();
      const s = this.#auditData?.stats || {};
      const pills = [
        { cls: 'ok', label: `Allow: ${Number(s.allow_total || 0).toLocaleString()}` },
        { cls: 'rls', label: `Allow+RLS: ${Number(s.allow_rls_total || 0).toLocaleString()}` },
        { cls: 'deny', label: `Deny: ${Number(s.deny_total || 0).toLocaleString()}` },
      ];
      for (const p of pills) {
        const span = document.createElement('span');
        span.className = `audit-pill ${p.cls}`;
        span.textContent = p.label;
        this.#auditStatsEl.append(span);
      }
    }

    this.#auditTableWrap.replaceChildren();
    const events = Array.isArray(this.#auditData?.events) ? [...this.#auditData.events].reverse() : [];
    const filtered =
      this.#auditDecisionFilter === 'all'
        ? events
        : events.filter((e) => e.decision === this.#auditDecisionFilter);

    if (filtered.length === 0) {
      const empty = document.createElement('div');
      empty.className = 'sql-schema-badge';
      empty.style.padding = '0.6rem';
      empty.textContent = 'No Cedar audit events recorded for this filter yet.';
      this.#auditTableWrap.append(empty);
      return;
    }

    const tbl = document.createElement('table');
    tbl.className = 'policy-matrix-table';
    tbl.id = 'studio-audit-table';

    const thead = document.createElement('thead');
    const htr = document.createElement('tr');
    for (const col of ['Time (UTC)', 'Role', 'Action', 'Dataset', 'Decision', 'µs', 'RLS']) {
      const th = document.createElement('th');
      th.scope = 'col';
      th.textContent = col;
      htr.append(th);
    }
    thead.append(htr);

    const tbody = document.createElement('tbody');
    for (const ev of filtered.slice(0, 100)) {
      const tr = document.createElement('tr');
      const ts = ev.ts_unix_ms
        ? new Date(ev.ts_unix_ms).toISOString().slice(11, 19)
        : '—';
      const rlsText = Array.isArray(ev.rls_predicates) && ev.rls_predicates.length > 0
        ? ev.rls_predicates.map((p) => `${p.col} ${p.op} ${p.val}`).join('; ')
        : '—';
      const cells = [
        ts,
        String(ev.role || '—'),
        String(ev.action || '—'),
        String(ev.dataset || '—'),
        String(ev.decision || '—'),
        String(ev.latency_us ?? 0),
        rlsText,
      ];
      cells.forEach((val, idx) => {
        const td = document.createElement('td');
        if (idx === 4) {
          const badge = document.createElement('span');
          badge.className = `audit-pill ${val === 'deny' ? 'deny' : val === 'allow_rls' ? 'rls' : 'ok'}`;
          badge.textContent = val;
          td.append(badge);
        } else {
          td.textContent = val;
        }
        tr.append(td);
      });
      tbody.append(tr);
    }
    tbl.append(thead, tbody);
    this.#auditTableWrap.append(tbl);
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
