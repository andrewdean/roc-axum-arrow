import {
  EditorState,
  Compartment,
  EditorView,
  keymap,
  lineNumbers,
  highlightActiveLine,
  highlightActiveLineGutter,
  drawSelection,
  placeholder,
  defaultKeymap,
  history,
  historyKeymap,
  syntaxHighlighting,
  HighlightStyle,
  bracketMatching,
  StreamLanguage,
  sql,
  PostgreSQL,
  autocompletion,
  closeBrackets,
  closeBracketsKeymap,
  completionKeymap,
  tags,
} from '/vendor/codemirror-sql.mjs';
import { tableFromIPC } from '/vendor/apache-arrow.mjs';

const OP_SCHEMA = 0x00;
const OP_PAGE   = 0x04;
const WORKBENCH_STORAGE_KEY = 'roc_arrow_sql_workbench_v1';
const REC_SEP = '\u001e';
const UNIT_SEP = '\u001f';

/**
 * Custom CodeMirror 6 StreamLanguage tokenizer for Apache DataFusion `EXPLAIN` plans.
 * Highlights physical & logical operators, plan keys (`predicate=`, `projection=`, `metrics=`),
 * Cedar RLS string literals (`'eur'`, `'gbp'`, `'nyse'`), numbers, and section headers.
 */
const DATAFUSION_OPERATORS = new Set([
  'ProjectionExec', 'FilterExec', 'ParquetExec', 'DataSourceExec', 'HashJoinExec',
  'NestedLoopJoinExec', 'CrossJoinExec', 'SortMergeJoinExec', 'AggregateExec',
  'SortExec', 'SortPreservingMergeExec', 'CoalesceBatchesExec', 'CoalescePartitionsExec',
  'RepartitionExec', 'MemoryExec', 'GlobalLimitExec', 'LocalLimitExec', 'UnionExec',
  'WindowAggExec', 'BoundedWindowAggExec', 'TableScan', 'Projection', 'Filter',
  'Aggregate', 'Join', 'Inner', 'Left', 'Right', 'Full', 'Sort', 'Limit', 'SubqueryAlias',
  'ViewTable', 'Distinct', 'Union', 'WindowAggr', 'CrossJoin', 'EmptyRelation',
]);

const datafusionPlanLanguage = StreamLanguage.define({
  token(stream) {
    if (stream.sol()) {
      if (stream.match(/^===\s*.*\s*===/)) return 'heading';
    }
    if (stream.eatSpace()) return null;
    if (stream.match(/^'(?:[^'\\]|\\.)*'/)) return 'string';
    if (stream.match(/^"(?:[^"\\]|\\.)*"/)) return 'string';
    if (stream.match(/^[a-z_][a-z0-9_]*(?==)/)) return 'propertyName';
    if (stream.match(/^(?:true|false|null|NULL|ASC|DESC|NULLS|FIRST|LAST|IN|AND|OR|NOT|IS|AS|ON)\b/)) {
      return 'keyword';
    }
    if (stream.match(/^-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/)) return 'number';
    if (stream.match(/^[A-Za-z_][A-Za-z0-9_]*/)) {
      const word = stream.current();
      if (DATAFUSION_OPERATORS.has(word) || word.endsWith('Exec')) return 'typeName';
      return 'variableName';
    }
    if (stream.match(/^[=<>!+\-*/:,\[\](){}]/)) return 'punctuation';
    stream.next();
    return null;
  },
});

const adaptiveHighlightStyle = HighlightStyle.define([
  { tag: tags.keyword, color: 'light-dark(#cf222e, #ff7b72)', fontWeight: '600' },
  { tag: tags.typeName, color: 'light-dark(#8250df, #d2a8ff)', fontWeight: '650' },
  { tag: tags.propertyName, color: 'light-dark(#0550ae, #79c0ff)', fontWeight: '600' },
  { tag: tags.string, color: 'light-dark(#0a3069, #a5d6ff)' },
  { tag: tags.number, color: 'light-dark(#0550ae, #79c0ff)' },
  { tag: tags.bool, color: 'light-dark(#953800, #ffa657)', fontWeight: '600' },
  { tag: tags.comment, color: 'light-dark(#6e7781, #8b949e)', fontStyle: 'italic' },
  { tag: tags.heading, color: 'light-dark(#116329, #56d364)', fontWeight: '700' },
  { tag: tags.operator, color: 'light-dark(#cf222e, #ff7b72)' },
  { tag: tags.punctuation, color: 'light-dark(#59636e, #8b949e)' },
  { tag: tags.variableName, color: 'light-dark(#1f2328, #e6edf3)' },
  { tag: tags.function(tags.variableName), color: 'light-dark(#8250df, #d2a8ff)' },
]);

const adaptiveEditorTheme = EditorView.theme({
  '&': {
    backgroundColor: 'var(--bg)',
    color: 'var(--text)',
    fontSize: '0.84rem',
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
    lineHeight: '1.5',
    maxHeight: '220px',
    minHeight: '92px',
  },
  '.cm-content': {
    padding: '0.55rem 0',
    caretColor: 'var(--accent)',
  },
  '.cm-line': {
    padding: '0 0.65rem',
  },
  '.cm-gutters': {
    backgroundColor: 'var(--surface)',
    color: 'var(--muted)',
    borderRight: '1px solid var(--border)',
    userSelect: 'none',
  },
  '.cm-activeLineGutter': {
    backgroundColor: 'var(--accent-soft)',
    color: 'var(--text)',
  },
  '.cm-activeLine': {
    backgroundColor: 'light-dark(rgba(9, 105, 218, 0.05), rgba(88, 166, 255, 0.08))',
  },
  '.cm-selectionBackground, ::selection': {
    backgroundColor: 'var(--accent-soft) !important',
  },
  '.cm-cursor': {
    borderLeftColor: 'var(--accent)',
  },
  '.cm-tooltip': {
    backgroundColor: 'var(--surface)',
    border: '1px solid var(--border)',
    color: 'var(--text)',
    borderRadius: '6px',
    boxShadow: '0 8px 24px rgba(0, 0, 0, 0.18)',
  },
  '.cm-tooltip-autocomplete > ul > li[aria-selected]': {
    backgroundColor: 'var(--accent-soft)',
    color: 'var(--text)',
  },
});

const explainViewerTheme = EditorView.theme({
  '&': {
    backgroundColor: 'var(--bg)',
    color: 'var(--text)',
    fontSize: '0.8rem',
    fontFamily: 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace',
    borderRadius: '6px',
    border: '1px solid var(--border)',
    overflow: 'hidden',
  },
  '.cm-scroller': {
    overflow: 'auto',
    lineHeight: '1.45',
    maxHeight: '300px',
    minHeight: '100px',
  },
  '.cm-content': { padding: '0.5rem 0' },
  '.cm-line': { padding: '0 0.65rem' },
  '.cm-gutters': {
    backgroundColor: 'var(--surface)',
    color: 'var(--muted)',
    borderRight: '1px solid var(--border)',
  },
});

/**
 * Lightweight, zero-dependency, string/comment/parenthesis-safe SQL formatter.
 * Splits top-level SQL clauses onto readable indented lines while preserving
 * quoted strings, identifiers, comments, and parenthesized subexpressions.
 */
function formatSqlQuery(raw) {
  const src = String(raw ?? '').trim();
  if (!src) return '';

  const tokens = [];
  let i = 0;
  while (i < src.length) {
    const ch = src[i];
    if (/\s/.test(ch)) {
      while (i < src.length && /\s/.test(src[i])) i++;
      tokens.push({ type: 'ws', text: ' ' });
      continue;
    }
    if (ch === "'" || ch === '"') {
      const q = ch;
      let j = i + 1;
      while (j < src.length) {
        if (src[j] === q) {
          if (src[j + 1] === q) {
            j += 2;
            continue;
          }
          j++;
          break;
        }
        j++;
      }
      tokens.push({ type: 'lit', text: src.slice(i, j) });
      i = j;
      continue;
    }
    if (ch === '-' && src[i + 1] === '-') {
      let j = i + 2;
      while (j < src.length && src[j] !== '\n') j++;
      tokens.push({ type: 'comment', text: src.slice(i, j) });
      i = j;
      continue;
    }
    if (ch === '/' && src[i + 1] === '*') {
      const end = src.indexOf('*/', i + 2);
      const j = end === -1 ? src.length : end + 2;
      tokens.push({ type: 'comment', text: src.slice(i, j) });
      i = j;
      continue;
    }
    if (ch === '(' || ch === ')' || ch === ',') {
      tokens.push({ type: 'punct', text: ch });
      i++;
      continue;
    }
    if (/[A-Za-z_]/.test(ch)) {
      let j = i + 1;
      while (j < src.length && /[A-Za-z0-9_$]/.test(src[j])) j++;
      tokens.push({ type: 'word', text: src.slice(i, j) });
      i = j;
      continue;
    }
    tokens.push({ type: 'other', text: ch });
    i++;
  }

  // Collapse whitespace and collect non-ws tokens for multi-word clause matching
  const nonWs = tokens.filter((t) => t.type !== 'ws');
  const CLAUSE_1 = new Set([
    'SELECT', 'FROM', 'WHERE', 'HAVING', 'LIMIT', 'OFFSET', 'JOIN', 'UNION', 'INTERSECT', 'EXCEPT',
  ]);
  const CLAUSE_2 = new Set([
    'GROUP BY', 'ORDER BY', 'INNER JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'FULL JOIN', 'CROSS JOIN', 'UNION ALL',
  ]);
  const CLAUSE_3 = new Set(['LEFT OUTER JOIN', 'RIGHT OUTER JOIN', 'FULL OUTER JOIN']);

  const lines = [];
  let cur = '';
  let depth = 0;
  let inSelectClause = false;

  const pushCur = () => {
    const trimmed = cur.replace(/\s+$/, '');
    if (trimmed.trim()) lines.push(trimmed);
    cur = '';
  };

  for (let idx = 0; idx < nonWs.length; idx++) {
    const tok = nonWs[idx];
    const u0 = tok.type === 'word' ? tok.text.toUpperCase() : '';
    const u1 = nonWs[idx + 1]?.type === 'word' ? nonWs[idx + 1].text.toUpperCase() : '';
    const u2 = nonWs[idx + 2]?.type === 'word' ? nonWs[idx + 2].text.toUpperCase() : '';

    if (depth === 0 && tok.type === 'word') {
      const tri = `${u0} ${u1} ${u2}`;
      const bi = `${u0} ${u1}`;
      if (CLAUSE_3.has(tri)) {
        pushCur();
        inSelectClause = false;
        cur = tri;
        idx += 2;
        continue;
      }
      if (CLAUSE_2.has(bi)) {
        pushCur();
        inSelectClause = false;
        cur = bi;
        idx += 1;
        continue;
      }
      if (CLAUSE_1.has(u0)) {
        pushCur();
        inSelectClause = u0 === 'SELECT';
        cur = u0;
        continue;
      }
      if (u0 === 'AND' || u0 === 'OR') {
        pushCur();
        cur = `  ${u0}`;
        continue;
      }
    }

    if (tok.text === '(') {
      const noSpaceBefore = cur.length === 0 || /[A-Za-z0-9_(]$/.test(cur);
      cur += noSpaceBefore ? '(' : ' (';
      depth++;
      continue;
    }
    if (tok.text === ')') {
      depth = Math.max(0, depth - 1);
      cur += ')';
      continue;
    }
    if (tok.text === ',') {
      cur += ',';
      if (depth === 0 && inSelectClause) {
        pushCur();
        cur = '  ';
      }
      continue;
    }
    if (tok.text === '.') {
      cur += '.';
      continue;
    }
    const prev = nonWs[idx - 1];
    const needsSpace =
      cur.length > 0 &&
      !cur.endsWith(' ') &&
      !cur.endsWith('(') &&
      !cur.endsWith('.') &&
      prev?.text !== '.';
    cur += (needsSpace ? ' ' : '') + tok.text;
  }
  pushCur();
  return lines.join('\n');
}

/**
 * 4th Air-Gapped Light-DOM Island: `<arrow-sql-editor>`
 * - Powered by vendored CodeMirror 6 (`/vendor/codemirror-sql.mjs`, zero CDN, zero Web Workers).
 * - Live AWS Cedar CLS-scoped table/column autocomplete fetched from `GET /api/schema`.
 * - Integrated read-only syntax-highlighted Apache DataFusion `EXPLAIN` plan viewer
 *   streaming Arrow IPC over the shared HMAC-authenticated `/ws/flight?mode=paged` ticket.
 */
class ArrowSqlEditor extends HTMLElement {
  static observedAttributes = [
    'sql-value',
    'explain',
    'role',
    'ticket',
    'ws-url',
    'active',
    'storage-seq',
    'history-json',
    'saved-json',
  ];

  #mountEl = null;
  #sqlHost = null;
  #schemaDrawer = null;
  #schemaToggleBtn = null;
  #cursorPosEl = null;
  #explainWrap = null;
  #explainHeaderMeta = null;
  #explainHost = null;
  #schemaStatusEl = null;

  #sqlView = null;
  #sqlLangCompartment = new Compartment();
  #explainWrapCompartment = new Compartment();
  #explainView = null;

  #schemaRole = '';
  #schemaTables = [];
  #explainWs = null;
  #explainLastTicket = '';
  #explainTab = 'both'; // 'both' | 'logical' | 'physical'
  #explainLineWrap = false;
  #explainPlans = { logical: '', physical: '' };
  #hydratedForActive = false;
  #lastWrittenPayload = '';

  get value() {
    if (this.#sqlView) return this.#sqlView.state.doc.toString();
    return this.getAttribute('sql-value') ?? '';
  }

  set value(next) {
    const str = String(next ?? '');
    if (this.#sqlView) {
      const curr = this.#sqlView.state.doc.toString();
      if (curr !== str) {
        this.#sqlView.dispatch({
          changes: { from: 0, to: curr.length, insert: str },
        });
      }
    }
  }

  connectedCallback() {
    if (this.#sqlView) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#buildDom();
    this.#mountSqlEditor();
    this.#loadSchemaAutocomplete();
    this.#syncExplainViewer();
    this.#syncStorage();
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (oldVal === newVal || !this.#sqlView) return;
    if (name === 'sql-value' && newVal != null) {
      const curr = this.#sqlView.state.doc.toString();
      if (curr !== newVal) {
        this.#sqlView.dispatch({
          changes: { from: 0, to: curr.length, insert: newVal },
        });
      }
    } else if (name === 'role') {
      this.#loadSchemaAutocomplete();
    } else if (name === 'explain' || name === 'ticket') {
      this.#syncExplainViewer();
    } else if (
      name === 'active' ||
      name === 'storage-seq' ||
      name === 'history-json' ||
      name === 'saved-json'
    ) {
      this.#syncStorage();
    }
  }

  #syncStorage() {
    if (this.getAttribute('active') !== 'true') {
      this.#hydratedForActive = false;
      this.#lastWrittenPayload = '';
      return;
    }

    const seq = Number(this.getAttribute('storage-seq') ?? '0') || 0;
    if (seq > 0) {
      const historyAttr = this.getAttribute('history-json') || '[]';
      const savedAttr = this.getAttribute('saved-json') || '[]';
      const payloadKey = `${seq}|${historyAttr}|${savedAttr}`;
      if (payloadKey === this.#lastWrittenPayload) return;
      this.#lastWrittenPayload = payloadKey;
      this.#hydratedForActive = true;
      try {
        const history = JSON.parse(historyAttr);
        const saved = JSON.parse(savedAttr);
        if (Array.isArray(history) && Array.isArray(saved)) {
          localStorage.setItem(WORKBENCH_STORAGE_KEY, JSON.stringify({ history, saved }));
        }
      } catch {
        // Ignore private-browsing quota or JSON errors
      }
      return;
    }

    if (seq === 0 && !this.#hydratedForActive) {
      this.#hydratedForActive = true;
      try {
        const raw = localStorage.getItem(WORKBENCH_STORAGE_KEY);
        if (!raw) return;
        const parsed = JSON.parse(raw);
        const history = Array.isArray(parsed?.history)
          ? parsed.history.filter((s) => typeof s === 'string' && s.trim()).slice(0, 5)
          : [];
        const saved = Array.isArray(parsed?.saved)
          ? parsed.saved
              .filter((q) => q && typeof q.name === 'string' && typeof q.sql === 'string' && q.sql.trim())
              .slice(0, 12)
          : [];
        if (history.length === 0 && saved.length === 0) return;

        const historyRaw = history.join(REC_SEP);
        const savedRaw = saved.map((q) => `${q.name}${UNIT_SEP}${q.sql}`).join(REC_SEP);
        // Defer slightly so Datastar's newly morphed `data-on:sql-hydrate` handler is active.
        setTimeout(() => {
          if (this.isConnected && this.getAttribute('active') === 'true') {
            this.dispatchEvent(
              new CustomEvent('sql-hydrate', {
                bubbles: true,
                detail: { historyRaw, savedRaw },
              }),
            );
          }
        }, 25);
      } catch {
        // Ignore unavailable or malformed localStorage
      }
    }
  }

  #buildDom() {
    this.#mountEl.replaceChildren();

    const shell = document.createElement('div');
    shell.className = 'sql-island-shell';

    const topMeta = document.createElement('div');
    topMeta.className = 'sql-island-meta';

    const leftWrap = document.createElement('div');
    leftWrap.className = 'sql-explain-title-row';

    const leftLabel = document.createElement('span');
    leftLabel.className = 'sql-island-title';
    leftLabel.textContent = 'SQL Editor · CodeMirror 6 (PostgreSQL / DataFusion)';

    this.#schemaStatusEl = document.createElement('span');
    this.#schemaStatusEl.className = 'sql-schema-badge';
    this.#schemaStatusEl.textContent = '⌘/Ctrl+Enter Run · ⌘/Ctrl+Shift+Enter Explain';

    leftWrap.append(leftLabel, this.#schemaStatusEl);

    const tools = document.createElement('div');
    tools.className = 'sql-island-tools';

    this.#cursorPosEl = document.createElement('span');
    this.#cursorPosEl.className = 'sql-schema-badge';
    this.#cursorPosEl.textContent = 'Ln 1, Col 1';

    const formatBtn = document.createElement('button');
    formatBtn.type = 'button';
    formatBtn.className = 'filter-btn';
    formatBtn.dataset.sqlAction = 'format';
    formatBtn.title = 'Format SQL query (Shift+Alt+F)';
    formatBtn.textContent = 'Format SQL';
    formatBtn.addEventListener('click', () => this.#formatActiveSql());

    this.#schemaToggleBtn = document.createElement('button');
    this.#schemaToggleBtn.type = 'button';
    this.#schemaToggleBtn.className = 'filter-btn';
    this.#schemaToggleBtn.dataset.sqlAction = 'schema';
    this.#schemaToggleBtn.setAttribute('aria-expanded', 'false');
    this.#schemaToggleBtn.title = 'Browse Cedar CLS-scoped tables & columns (click to insert)';
    this.#schemaToggleBtn.textContent = 'Schema';
    this.#schemaToggleBtn.addEventListener('click', () => {
      if (!this.#schemaDrawer) return;
      const open = this.#schemaDrawer.hidden;
      this.#schemaDrawer.hidden = !open;
      this.#schemaToggleBtn.classList.toggle('active', open);
      this.#schemaToggleBtn.setAttribute('aria-expanded', String(open));
    });

    tools.append(this.#cursorPosEl, formatBtn, this.#schemaToggleBtn);
    topMeta.append(leftWrap, tools);

    this.#schemaDrawer = document.createElement('div');
    this.#schemaDrawer.className = 'sql-schema-drawer';
    this.#schemaDrawer.hidden = true;

    this.#sqlHost = document.createElement('div');
    this.#sqlHost.className = 'sql-cm-editor-host';

    // Collapsible syntax-highlighted DataFusion EXPLAIN plan panel
    this.#explainWrap = document.createElement('div');
    this.#explainWrap.className = 'sql-explain-panel';
    this.#explainWrap.hidden = true;

    const expHead = document.createElement('div');
    expHead.className = 'sql-explain-head';

    const expLeft = document.createElement('div');
    expLeft.className = 'sql-explain-title-row';
    const expTitle = document.createElement('strong');
    expTitle.textContent = 'DataFusion EXPLAIN Plan';
    this.#explainHeaderMeta = document.createElement('span');
    this.#explainHeaderMeta.className = 'sql-schema-badge';
    this.#explainHeaderMeta.textContent = 'Syntax Highlighted';
    expLeft.append(expTitle, this.#explainHeaderMeta);

    const expTabs = document.createElement('div');
    expTabs.className = 'sql-explain-tabs';
    for (const [id, label] of [
      ['both', 'Both'],
      ['logical', 'Logical Plan'],
      ['physical', 'Physical Plan'],
    ]) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = id === this.#explainTab ? 'filter-btn active' : 'filter-btn';
      btn.dataset.planTab = id;
      btn.textContent = label;
      btn.addEventListener('click', () => {
        this.#explainTab = id;
        for (const b of expTabs.querySelectorAll('button[data-plan-tab]')) {
          b.classList.toggle('active', b.dataset.planTab === id);
        }
        this.#renderExplainText();
      });
      expTabs.append(btn);
    }

    const wrapBtn = document.createElement('button');
    wrapBtn.type = 'button';
    wrapBtn.className = 'filter-btn';
    wrapBtn.dataset.planAction = 'wrap';
    wrapBtn.setAttribute('aria-pressed', 'false');
    wrapBtn.textContent = 'Wrap';
    wrapBtn.addEventListener('click', () => {
      this.#explainLineWrap = !this.#explainLineWrap;
      wrapBtn.classList.toggle('active', this.#explainLineWrap);
      wrapBtn.setAttribute('aria-pressed', String(this.#explainLineWrap));
      if (this.#explainView) {
        this.#explainView.dispatch({
          effects: this.#explainWrapCompartment.reconfigure(
            this.#explainLineWrap ? EditorView.lineWrapping : [],
          ),
        });
      }
    });
    expTabs.append(wrapBtn);

    const copyBtn = document.createElement('button');
    copyBtn.type = 'button';
    copyBtn.className = 'filter-btn';
    copyBtn.textContent = 'Copy Plan';
    copyBtn.addEventListener('click', () => {
      const txt = this.#formatExplainText();
      if (navigator.clipboard && txt) navigator.clipboard.writeText(txt).catch(() => {});
      copyBtn.textContent = 'Copied!';
      setTimeout(() => {
        copyBtn.textContent = 'Copy Plan';
      }, 1400);
    });
    expTabs.append(copyBtn);

    expHead.append(expLeft, expTabs);

    this.#explainHost = document.createElement('div');
    this.#explainHost.className = 'sql-explain-cm-host';

    this.#explainWrap.append(expHead, this.#explainHost);
    shell.append(topMeta, this.#schemaDrawer, this.#sqlHost, this.#explainWrap);
    this.#mountEl.append(shell);
  }

  #formatActiveSql() {
    if (!this.#sqlView) return;
    const curr = this.#sqlView.state.doc.toString();
    const formatted = formatSqlQuery(curr);
    if (formatted && formatted !== curr) {
      this.#sqlView.dispatch({
        changes: { from: 0, to: curr.length, insert: formatted },
      });
    }
    this.#sqlView.focus();
  }

  #insertAtCursor(text) {
    if (!this.#sqlView) return;
    const { from, to } = this.#sqlView.state.selection.main;
    this.#sqlView.dispatch({
      changes: { from, to, insert: text },
      selection: { anchor: from + text.length },
    });
    this.#sqlView.focus();
  }

  #renderSchemaDrawer() {
    if (!this.#schemaDrawer) return;
    this.#schemaDrawer.replaceChildren();
    if (this.#schemaTables.length === 0) {
      const empty = document.createElement('span');
      empty.className = 'sql-schema-badge';
      empty.textContent = 'No Cedar-authorized tables available for this role.';
      this.#schemaDrawer.append(empty);
      return;
    }
    for (const tbl of this.#schemaTables) {
      const card = document.createElement('div');
      card.className = 'sql-schema-table';
      card.dataset.tableName = tbl.name;

      const tblBtn = document.createElement('button');
      tblBtn.type = 'button';
      tblBtn.className = 'sql-schema-table-btn';
      tblBtn.textContent = tbl.name;
      tblBtn.title = `Insert table name "${tbl.name}" at cursor`;
      tblBtn.addEventListener('click', () => this.#insertAtCursor(tbl.name));

      const colsWrap = document.createElement('div');
      colsWrap.className = 'sql-schema-cols';
      for (const col of tbl.columns || []) {
        const chip = document.createElement('button');
        chip.type = 'button';
        chip.className = 'sql-schema-col-chip';
        chip.dataset.colName = col.name;
        chip.title = `Insert "${col.name}" (${col.data_type || 'any'}) at cursor`;
        const nameNode = document.createTextNode(col.name);
        const typeSpan = document.createElement('span');
        typeSpan.className = 'sql-schema-col-type';
        typeSpan.textContent = String(col.data_type || '').replace(/\(.*\)/, '');
        chip.append(nameNode, typeSpan);
        chip.addEventListener('click', () => this.#insertAtCursor(col.name));
        colsWrap.append(chip);
      }

      card.append(tblBtn, colsWrap);
      this.#schemaDrawer.append(card);
    }
  }

  #mountSqlEditor() {
    const initialDoc = this.getAttribute('sql-value') ?? '';
    const runBindings = keymap.of([
      {
        key: 'Mod-Enter',
        run: (view) => {
          this.dispatchEvent(
            new CustomEvent('sql-run', {
              bubbles: true,
              detail: { sql: view.state.doc.toString() },
            }),
          );
          return true;
        },
      },
      {
        key: 'Mod-Shift-Enter',
        run: (view) => {
          this.dispatchEvent(
            new CustomEvent('sql-explain', {
              bubbles: true,
              detail: { sql: view.state.doc.toString() },
            }),
          );
          return true;
        },
      },
      {
        key: 'Shift-Alt-f',
        run: () => {
          this.#formatActiveSql();
          return true;
        },
      },
    ]);

    const cursorListener = EditorView.updateListener.of((update) => {
      if ((update.selectionSet || update.docChanged) && this.#cursorPosEl) {
        const head = update.state.selection.main.head;
        const line = update.state.doc.lineAt(head);
        const col = head - line.from + 1;
        this.#cursorPosEl.textContent = `Ln ${line.number}, Col ${col}`;
      }
    });

    const state = EditorState.create({
      doc: initialDoc,
      extensions: [
        runBindings,
        cursorListener,
        lineNumbers(),
        highlightActiveLineGutter(),
        highlightActiveLine(),
        drawSelection(),
        EditorView.lineWrapping,
        history(),
        bracketMatching(),
        closeBrackets(),
        autocompletion(),
        placeholder('SELECT ... FROM trades t JOIN venues v ON t.venue = v.venue'),
        this.#sqlLangCompartment.of(
          sql({ dialect: PostgreSQL, upperCaseKeywords: true }),
        ),
        syntaxHighlighting(adaptiveHighlightStyle),
        adaptiveEditorTheme,
        keymap.of([
          ...closeBracketsKeymap,
          ...completionKeymap,
          ...defaultKeymap,
          ...historyKeymap,
        ]),
        EditorView.contentAttributes.of({
          'aria-label': 'Read-only DataFusion SQL query',
          spellcheck: 'false',
        }),
      ],
    });

    this.#sqlView = new EditorView({ state, parent: this.#sqlHost });
  }

  async #loadSchemaAutocomplete() {
    const role = (this.getAttribute('role') ?? 'admin').trim() || 'admin';
    if (role === this.#schemaRole) return;
    this.#schemaRole = role;

    try {
      const res = await fetch(`/api/schema?role=${encodeURIComponent(role)}`);
      if (!res.ok) return;
      const data = await res.json();
      const schema = {};
      const tableNames = [];
      this.#schemaTables = [];
      for (const tbl of data.tables || []) {
        if (!tbl?.name) continue;
        tableNames.push(tbl.name);
        schema[tbl.name] = (tbl.columns || []).map((c) => c.name);
        this.#schemaTables.push(tbl);
      }
      this.#renderSchemaDrawer();
      if (this.#schemaToggleBtn) {
        this.#schemaToggleBtn.textContent = `Schema (${tableNames.length})`;
      }
      if (this.#sqlView) {
        this.#sqlView.dispatch({
          effects: this.#sqlLangCompartment.reconfigure(
            sql({
              dialect: PostgreSQL,
              upperCaseKeywords: true,
              schema,
              defaultTable: tableNames[0] || undefined,
            }),
          ),
        });
      }
      if (this.#schemaStatusEl && tableNames.length > 0) {
        this.#schemaStatusEl.textContent =
          `Cedar Schema Autocomplete: ${tableNames.join(', ')} · ⌘/Ctrl+Enter Run · ⌘/Ctrl+Shift+Enter Explain`;
      }
    } catch {
      // Non-fatal: SQL syntax highlighting still works without schema metadata
    }
  }

  #closeExplainWs() {
    if (this.#explainWs) {
      this.#explainWs.onclose = null;
      this.#explainWs.onerror = null;
      this.#explainWs.onmessage = null;
      this.#explainWs.close();
      this.#explainWs = null;
    }
  }

  #syncExplainViewer() {
    const isExplain = this.getAttribute('explain') === 'true';
    const ticket = (this.getAttribute('ticket') ?? '').trim();

    if (!isExplain || !ticket) {
      this.#closeExplainWs();
      this.#explainLastTicket = '';
      if (this.#explainWrap) this.#explainWrap.hidden = true;
      return;
    }

    if (this.#explainWrap) this.#explainWrap.hidden = false;
    if (ticket === this.#explainLastTicket) return;
    this.#explainLastTicket = ticket;

    this.#closeExplainWs();
    this.#explainPlans = { logical: '', physical: '' };
    if (this.#explainHeaderMeta) this.#explainHeaderMeta.textContent = 'Loading plan…';
    this.#mountOrUpdateExplainDoc('Loading DataFusion EXPLAIN plan…');

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const params = new URLSearchParams({ ticket, mode: 'paged' });
    const ws = new WebSocket(`${proto}//${location.host}${wsPath}?${params.toString()}`);
    ws.binaryType = 'arraybuffer';
    this.#explainWs = ws;

    let schemaBytes = null;

    ws.onmessage = ({ data }) => {
      if (this.#explainWs !== ws) return;

      if (typeof data === 'string') {
        try {
          const msg = JSON.parse(data);
          if (msg.type === 'ready') {
            ws.send(JSON.stringify({ reqId: 1, start: 0, end: 10 }));
          } else if (msg.type === 'error') {
            this.#mountOrUpdateExplainDoc(`-- SQL Error: ${msg.message || 'failed to explain query'}`);
            if (this.#explainHeaderMeta) this.#explainHeaderMeta.textContent = 'SQL Error';
            this.#closeExplainWs();
          }
        } catch {
          // ignore
        }
        return;
      }

      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;
      const op = bytes[0];

      if (op === OP_SCHEMA) {
        schemaBytes = bytes.subarray(1);
        return;
      }

      if (op === OP_PAGE && schemaBytes && bytes.length > 5) {
        try {
          const table = tableFromIPC([schemaBytes, bytes.subarray(5)]);
          const typeCol = table.getChild('plan_type') ?? table.getChildAt(0);
          const planCol = table.getChild('plan') ?? table.getChildAt(1);
          let logical = '';
          let physical = '';
          for (let i = 0; i < table.numRows; i++) {
            const pt = String(typeCol?.get(i) ?? '').toLowerCase();
            const txt = String(planCol?.get(i) ?? '');
            if (pt.includes('logical')) logical = txt;
            else if (pt.includes('physical')) physical = txt;
          }
          this.#explainPlans = { logical, physical };
          if (this.#explainHeaderMeta) {
            const execMatches = physical.match(/\b[A-Z][A-Za-z0-9]*Exec\b/g) || [];
            const hasFilter = /\bFilterExec\b|\bFilter:|\bpredicate=/.test(physical + '\n' + logical);
            const hasPruning = /\bParquetExec\b|\bprojection=/.test(physical + '\n' + logical);
            const tags = [`${execMatches.length} physical ops`];
            if (hasFilter) tags.push('Filter/RLS Pushdown');
            if (hasPruning) tags.push('Column Pruning');
            this.#explainHeaderMeta.textContent = tags.join(' · ');
          }
          this.#renderExplainText();
        } catch {
          this.#mountOrUpdateExplainDoc('-- Unable to decode EXPLAIN Arrow IPC batch');
        } finally {
          this.#closeExplainWs();
        }
      }
    };

    ws.onerror = () => {
      if (this.#explainWs === ws && this.#explainHeaderMeta) {
        this.#explainHeaderMeta.textContent = 'Plan stream error';
      }
    };
  }

  #formatExplainText() {
    const { logical, physical } = this.#explainPlans;
    if (this.#explainTab === 'logical') {
      return logical ? `=== LOGICAL PLAN ===\n${logical}` : '(no logical plan)';
    }
    if (this.#explainTab === 'physical') {
      return physical ? `=== PHYSICAL PLAN ===\n${physical}` : '(no physical plan)';
    }
    const parts = [];
    if (logical) parts.push(`=== LOGICAL PLAN ===\n${logical}`);
    if (physical) parts.push(`=== PHYSICAL PLAN ===\n${physical}`);
    return parts.join('\n\n') || '(no plan returned)';
  }

  #renderExplainText() {
    this.#mountOrUpdateExplainDoc(this.#formatExplainText());
  }

  #mountOrUpdateExplainDoc(text) {
    if (!this.#explainHost) return;
    if (!this.#explainView) {
      const state = EditorState.create({
        doc: text,
        extensions: [
          lineNumbers(),
          this.#explainWrapCompartment.of(
            this.#explainLineWrap ? EditorView.lineWrapping : [],
          ),
          EditorState.readOnly.of(true),
          EditorView.editable.of(false),
          datafusionPlanLanguage,
          syntaxHighlighting(adaptiveHighlightStyle),
          explainViewerTheme,
          EditorView.contentAttributes.of({
            'aria-label': 'Syntax-highlighted DataFusion EXPLAIN plan',
          }),
        ],
      });
      this.#explainView = new EditorView({ state, parent: this.#explainHost });
    } else {
      const curr = this.#explainView.state.doc.toString();
      if (curr !== text) {
        this.#explainView.dispatch({
          changes: { from: 0, to: curr.length, insert: text },
        });
      }
    }
  }

  disconnectedCallback() {
    this.#closeExplainWs();
    this.#sqlView?.destroy();
    this.#sqlView = null;
    this.#explainView?.destroy();
    this.#explainView = null;
    this.#schemaRole = '';
    this.#explainLastTicket = '';
    this.#hydratedForActive = false;
    this.#lastWrittenPayload = '';
  }
}

if (!customElements.get('arrow-sql-editor')) {
  customElements.define('arrow-sql-editor', ArrowSqlEditor);
}
