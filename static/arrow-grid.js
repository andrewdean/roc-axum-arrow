import { DataType, tableFromIPC } from 'https://cdn.jsdelivr.net/npm/apache-arrow@18/+esm';
import { AllCommunityModule, ModuleRegistry, createGrid } from 'https://cdn.jsdelivr.net/npm/ag-grid-community@33/+esm';

ModuleRegistry.registerModules([AllCommunityModule]);

const OP_SCHEMA = 0x00;
const OP_PAGE   = 0x04;

const INT_FMT = new Intl.NumberFormat('en-US');
const DEC_FMT = new Intl.NumberFormat('en-US', { maximumFractionDigits: 4 });
const USD_FMT = new Intl.NumberFormat('en-US', {
  style: 'currency',
  currency: 'USD',
  minimumFractionDigits: 2,
  maximumFractionDigits: 4,
});

const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

function formatIsoDate(v) {
  if (v == null || v === '') return '—';
  if (typeof v === 'string') return v;
  const d = v instanceof Date ? v : new Date(v);
  return Number.isNaN(d.getTime()) ? String(v) : d.toISOString().slice(0, 10);
}

function formatUsdFast(v) {
  if (typeof v !== 'number') return '—';
  if (v >= 0 && v < 1000) return '$' + v.toFixed(2);
  return USD_FMT.format(v);
}

function formatIntFast(v) {
  if (typeof v !== 'number') return v ?? '—';
  if (v > -1000 && v < 1000) return String(v);
  return INT_FMT.format(v);
}

/** Direct columnar Arrow -> JS row materialization for a 500-row viewport block. */
function materializeRows(table, colMeta) {
  const numRows = table.numRows;
  const numCols = colMeta.length;
  const cols = new Array(numCols);
  for (let c = 0; c < numCols; c++) {
    cols[c] = table.getChildAt(c);
  }

  const rows = new Array(numRows);
  for (let r = 0; r < numRows; r++) {
    const obj = {};
    for (let c = 0; c < numCols; c++) {
      const meta = colMeta[c];
      let val = cols[c].get(r);
      if (meta.isBigInt && typeof val === 'bigint') {
        val = val >= MIN_SAFE && val <= MAX_SAFE ? Number(val) : val.toString();
      } else if (meta.isDate && val != null) {
        val = formatIsoDate(val);
      }
      obj[meta.name] = val;
    }
    rows[r] = obj;
  }
  return rows;
}

function titleCase(name) {
  return name
    .split('_')
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join(' ');
}

function columnDefForField(field, overrides) {
  const name = field.name;
  const cfg = overrides[name] ?? {};
  const isInt = DataType.isInt(field.type);
  const isFloat = DataType.isFloat(field.type);
  const isBool = DataType.isBool(field.type);
  const isDate = DataType.isDate(field.type);

  const def = {
    field: name,
    headerName: cfg.header ?? titleCase(name),
    sortable: true,
    flex: 1,
    minWidth: cfg.minWidth ?? 120,
    filter: isInt || isFloat ? 'agNumberColumnFilter' : 'agTextColumnFilter',
  };

  if (cfg.maxWidth) def.maxWidth = cfg.maxWidth;

  const fmt = cfg.format ?? (isDate ? 'date' : isBool ? 'bool' : isFloat ? 'dec' : isInt ? 'int' : 'text');
  if (cfg.align === 'right' || fmt === 'usd' || fmt === 'int' || fmt === 'dec') {
    def.type = 'rightAligned';
  }
  if (cfg.mono || fmt === 'id' || fmt === 'usd' || fmt === 'int' || fmt === 'dec' || fmt === 'date') {
    def.cellClass = 'mono-cell';
  }

  if (fmt === 'usd') {
    def.valueFormatter = (p) => formatUsdFast(p.value);
  } else if (fmt === 'int') {
    def.valueFormatter = (p) => formatIntFast(p.value);
  } else if (fmt === 'dec') {
    def.valueFormatter = (p) => (typeof p.value === 'number' ? DEC_FMT.format(p.value) : (p.value ?? '—'));
  } else if (fmt === 'id') {
    def.valueFormatter = (p) => (p.value == null ? '—' : String(p.value));
  } else if (fmt === 'date') {
    def.valueFormatter = (p) => formatIsoDate(p.value);
  } else if (fmt === 'bool') {
    def.valueFormatter = (p) => (p.value == null ? '—' : p.value ? 'Yes' : 'No');
  } else {
    def.valueFormatter = (p) => (p.value == null || p.value === '' ? '—' : String(p.value));
  }

  return def;
}

class ArrowGrid extends HTMLElement {
  static observedAttributes = ['ticket', 'col-config'];

  #mountEl = null;
  #gridApi = null;
  #ws = null;
  #schemaBytes = null;
  #schemaKey = '';
  #colMeta = [];
  #queryTimer = null;
  #rowCount = 0;
  #queryMs = null;
  #suppressQueryEvents = false;
  #awaitingTicket = false;
  #nextReqId = 0;
  #pendingPages = new Map();

  get ticket() {
    return this.getAttribute('ticket') ?? '';
  }

  set ticket(v) {
    if (v) this.setAttribute('ticket', v);
    else this.removeAttribute('ticket');
  }

  #parseColConfig() {
    const raw = this.getAttribute('col-config');
    if (!raw) return {};
    try {
      return JSON.parse(raw);
    } catch {
      return {};
    }
  }

  connectedCallback() {
    if (this.#gridApi) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#gridApi = createGrid(this.#mountEl, {
      theme: 'legacy',
      rowModelType: 'infinite',
      cacheBlockSize: 500,
      maxBlocksInCache: 20,
      maxConcurrentDatasourceRequests: 2,
      blockLoadDebounceMillis: 16,
      infiniteInitialRowCount: 1,
      rowBuffer: 25,
      rowSelection: { mode: 'singleRow', enableClickSelection: true, checkboxes: false },
      animateRows: false,
      defaultColDef: { resizable: true },

      onRowSelected: (e) => {
        if (!e.node.isSelected() || !e.node.data) return;
        const idCol = this.getAttribute('row-id') ?? 'id';
        const rawId = e.node.data[idCol];
        if (rawId == null) return;
        this.dispatchEvent(new CustomEvent('grid-row-selected', {
          bubbles: true,
          detail: { rowId: String(rawId) },
        }));
      },

      onSortChanged: () => this.#scheduleQueryChange(),
      onFilterChanged: () => this.#scheduleQueryChange(),
    });

    const initialTicket = this.getAttribute('ticket');
    if (initialTicket) this.#connect(initialTicket);
  }

  #scheduleQueryChange() {
    if (this.#suppressQueryEvents) return;
    this.#awaitingTicket = true;
    clearTimeout(this.#queryTimer);
    this.#queryTimer = setTimeout(() => {
      if (!this.#gridApi || this.#suppressQueryEvents) return;
      const sort = this.#gridApi
        .getColumnState()
        .filter((c) => c.sort)
        .sort((a, b) => (a.sortIndex ?? 0) - (b.sortIndex ?? 0))
        .map((c) => ({ col: c.colId, dir: c.sort }));
      const filter = this.#gridApi.getFilterModel();

      this.dispatchEvent(new CustomEvent('grid-query-changed', {
        bubbles: true,
        detail: { sort, filter },
      }));
    }, 50);
  }

  #failPendingPages() {
    for (const p of this.#pendingPages.values()) {
      try { p.fail(); } catch { /* ignore */ }
    }
    this.#pendingPages.clear();
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (name === 'ticket' && oldVal !== newVal && this.#gridApi) {
      this.#failPendingPages();
      this.#schemaBytes = null;
      this.#rowCount = 0;
      this.#queryMs = null;
      this.#awaitingTicket = false;
      this.#emitStats('streaming');
      this.#connect(newVal);
    }
  }

  #emitStats(status) {
    this.dispatchEvent(new CustomEvent('grid-stats', {
      bubbles: true,
      detail: { rowCount: this.#rowCount, queryMs: this.#queryMs, status },
    }));
  }

  #installDatasource(ws, totalRows) {
    const self = this;
    this.#gridApi.setGridOption('infiniteInitialRowCount', totalRows > 0 ? Math.min(totalRows, 500) : 0);
    this.#gridApi.setGridOption('datasource', {
      getRows(params) {
        if (self.#ws !== ws || self.#awaitingTicket || ws.readyState !== WebSocket.OPEN) {
          params.failCallback();
          return;
        }
        if (totalRows === 0 || params.startRow >= totalRows) {
          params.successCallback([], totalRows);
          return;
        }
        const reqId = (++self.#nextReqId) >>> 0;
        self.#pendingPages.set(reqId, {
          success: params.successCallback,
          fail: params.failCallback,
          totalRows,
        });
        ws.send(JSON.stringify({ reqId, start: params.startRow, end: params.endRow }));
      },
    });
  }

  #connect(ticket) {
    this.#ws?.close();
    this.#ws = null;
    this.#failPendingPages();
    if (!ticket) return;

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const wsUrl = `${proto}//${location.host}${wsPath}?ticket=${encodeURIComponent(ticket)}&mode=paged`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;

    ws.onerror = () => {
      if (this.#ws === ws) this.#emitStats('error');
    };

    ws.onmessage = ({ data }) => {
      if (this.#ws !== ws || !this.#gridApi) return;

      // Text control frame: {"type":"ready","totalRows":N,"queryMs":...}
      if (typeof data === 'string') {
        try {
          const msg = JSON.parse(data);
          if (msg.type === 'ready') {
            this.#rowCount = msg.totalRows ?? 0;
            this.#queryMs = typeof msg.queryMs === 'number' ? msg.queryMs : null;
            this.#awaitingTicket = false;
            this.#emitStats('live');
            this.#installDatasource(ws, this.#rowCount);
          }
        } catch {
          // ignore malformed control frames
        }
        return;
      }

      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;

      const op = bytes[0];
      if (op === OP_SCHEMA) {
        const payload = bytes.subarray(1);
        this.#schemaBytes = payload;
        const emptyTable = tableFromIPC(payload);
        const fields = emptyTable.schema.fields;
        this.#colMeta = fields.map((f) => ({
          name: f.name,
          isBigInt: DataType.isInt(f.type) && f.type.bitWidth === 64,
          isDate: DataType.isDate(f.type),
        }));
        const colConfigRaw = this.getAttribute('col-config') ?? '';
        const nextKey = `${fields.map((f) => f.name).join(',')}|${colConfigRaw}`;
        if (nextKey !== this.#schemaKey) {
          const schemaChanged = this.#schemaKey.split('|')[0] !== fields.map((f) => f.name).join(',');
          this.#schemaKey = nextKey;
          const overrides = this.#parseColConfig();
          this.#suppressQueryEvents = true;
          try {
            if (schemaChanged) this.#gridApi.setFilterModel(null);
            this.#gridApi.setGridOption('columnDefs', fields.map((f) => columnDefForField(f, overrides)));
          } finally {
            setTimeout(() => { this.#suppressQueryEvents = false; }, 0);
          }
        }
        return;
      }

      if (op === OP_PAGE && bytes.length >= 5 && this.#schemaBytes) {
        const reqId = new DataView(data, 1, 4).getUint32(0, true);
        const pending = this.#pendingPages.get(reqId);
        if (!pending) return;
        this.#pendingPages.delete(reqId);

        const payload = bytes.subarray(5);
        if (payload.length === 0) {
          pending.success([], pending.totalRows);
          return;
        }
        const table = tableFromIPC([this.#schemaBytes, payload]);
        const rows = materializeRows(table, this.#colMeta);
        pending.success(rows, pending.totalRows);
      }
    };
  }

  disconnectedCallback() {
    clearTimeout(this.#queryTimer);
    this.#ws?.close();
    this.#ws = null;
    this.#pendingPages.clear();
    this.#gridApi?.destroy();
    this.#gridApi = null;
    this.#schemaBytes = null;
    this.#schemaKey = '';
  }
}

if (!customElements.get('arrow-grid')) {
  customElements.define('arrow-grid', ArrowGrid);
}
