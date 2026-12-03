import { DataType, tableFromIPC } from '/vendor/apache-arrow.mjs';
import { AllCommunityModule, ModuleRegistry, createGrid } from '/vendor/ag-grid-community.mjs';

ModuleRegistry.registerModules([AllCommunityModule]);

const OP_SCHEMA = 0x00;
const OP_UPSERT = 0x02;
const OP_REMOVE = 0x03;
const OP_PAGE   = 0x04;
const MAX_LIVE_OVERLAY = 200;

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
  static observedAttributes = ['ticket', 'col-config', 'live', 'clear-seq'];

  #mountEl = null;
  #gridApi = null;
  #ws = null;
  #schemaBytes = null;
  #schemaKey = '';
  #colMeta = [];
  #queryTimer = null;
  #baseRowCount = 0;
  #rowCount = 0;
  #queryMs = null;
  #liveRows = [];
  #liveDeltaTotal = 0;
  #liveTicks = 0;
  #suppressQueryEvents = false;
  #awaitingTicket = false;
  #nextReqId = 0;
  #pendingPages = new Map();
  #lastConnKey = '';
  #receivedReady = false;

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
        const entries = Object.entries(e.node.data).filter(([k]) => k && !k.startsWith('__'));
        if (!entries.length) return;
        const rawId = e.node.data[idCol] ?? ((e.rowIndex ?? 0) + 1);
        if (rawId == null) return;
        const rowFields = entries
          .slice(0, 12)
          .map(([k, v]) => {
            const cleanK = String(k).replace(/[\r\n=]/g, ' ').trim();
            const cleanV = (v == null ? '—' : String(v)).replace(/[\r\n]/g, ' ').trim().slice(0, 120);
            return `${cleanK}=${cleanV}`;
          })
          .join('\n');
        this.dispatchEvent(new CustomEvent('grid-row-selected', {
          bubbles: true,
          detail: { rowId: String(rawId), rowFields },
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
    if (name === 'clear-seq' && oldVal !== newVal && this.#gridApi) {
      this.#suppressQueryEvents = true;
      try {
        this.#gridApi.setFilterModel(null);
        this.#gridApi.applyColumnState({ defaultState: { sort: null } });
      } finally {
        setTimeout(() => { this.#suppressQueryEvents = false; }, 0);
      }
      return;
    }

    if ((name === 'ticket' || name === 'live') && oldVal !== newVal && this.#gridApi) {
      const ticket = this.getAttribute('ticket') ?? '';
      const live = this.getAttribute('live') === 'true';
      if (!ticket) {
        this.#ws?.close();
        this.#ws = null;
        this.#lastConnKey = '';
        this.#failPendingPages();
        this.#gridApi.setGridOption('columnDefs', []);
        this.#gridApi.setGridOption('datasource', {
          getRows: (p) => p.successCallback([], 0),
        });
        this.#rowCount = 0;
        this.#emitStats('live');
        return;
      }
      const connKey = `${ticket}|${live}`;
      if (connKey === this.#lastConnKey) return;
      this.#lastConnKey = connKey;

      this.#failPendingPages();
      this.#schemaBytes = null;
      this.#baseRowCount = 0;
      this.#rowCount = 0;
      this.#liveRows = [];
      this.#liveDeltaTotal = 0;
      this.#liveTicks = 0;
      this.#queryMs = null;
      this.#awaitingTicket = false;
      this.#emitStats('streaming');
      this.#connect(ticket, live);
    }
  }

  #emitStats(status, errorMessage = '') {
    const live = this.getAttribute('live') === 'true';
    this.dispatchEvent(new CustomEvent('grid-stats', {
      bubbles: true,
      detail: {
        rowCount: this.#rowCount,
        queryMs: this.#queryMs,
        status,
        live,
        liveTicks: this.#liveTicks,
        errorMessage,
      },
    }));
  }

  #installDatasource(ws) {
    const self = this;
    const initCount = self.#rowCount > 0 ? Math.min(self.#rowCount, 500) : 0;
    this.#gridApi.setGridOption('infiniteInitialRowCount', initCount);
    this.#gridApi.setGridOption('datasource', {
      getRows(params) {
        if (self.#ws !== ws || self.#awaitingTicket || ws.readyState !== WebSocket.OPEN) {
          params.failCallback();
          return;
        }
        const liveLen = self.#liveRows.length;
        const total = self.#baseRowCount + liveLen;
        if (total === 0 || params.startRow >= total) {
          params.successCallback([], total);
          return;
        }

        // Prepend live CDC rows at the top of the infinite viewport while seamlessly paging
        // all historical Arrow rows underneath.
        const overlaySlice =
          params.startRow < liveLen
            ? self.#liveRows.slice(params.startRow, Math.min(params.endRow, liveLen))
            : [];
        const histStart = Math.max(0, params.startRow - liveLen);
        const histEnd = Math.max(0, params.endRow - liveLen);

        if (histEnd <= histStart || histStart >= self.#baseRowCount) {
          params.successCallback(overlaySlice, total);
          return;
        }

        const reqId = (++self.#nextReqId) >>> 0;
        self.#pendingPages.set(reqId, {
          success: params.successCallback,
          fail: params.failCallback,
          prefix: overlaySlice,
        });
        ws.send(JSON.stringify({ reqId, start: histStart, end: histEnd }));
      },
    });
  }

  #connect(ticket, live = this.getAttribute('live') === 'true') {
    this.#ws?.close();
    this.#ws = null;
    this.#failPendingPages();
    if (!ticket) return;
    this.#lastConnKey = `${ticket}|${live}`;

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const liveParam = live ? '&live=true' : '';
    const wsUrl = `${proto}//${location.host}${wsPath}?ticket=${encodeURIComponent(ticket)}&mode=paged${liveParam}`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;
    this.#receivedReady = false;

    ws.onerror = () => {
      if (this.#ws === ws) this.#emitStats('error');
    };

    ws.onclose = () => {
      // If the socket closed before receiving `ready` (e.g. 300s HMAC ticket expired after idle),
      // request a fresh ticket from the control plane automatically.
      if (this.#ws === ws && !this.#receivedReady) {
        this.dispatchEvent(new CustomEvent('ticket-expired', { bubbles: true }));
      }
    };

    ws.onmessage = ({ data }) => {
      if (this.#ws !== ws || !this.#gridApi) return;

      // Text control frame: {"type":"ready","totalRows":N,"queryMs":...,"live":bool}
      if (typeof data === 'string') {
        try {
          const msg = JSON.parse(data);
          if (msg.type === 'ready') {
            this.#receivedReady = true;
            this.#baseRowCount = msg.totalRows ?? 0;
            this.#rowCount = this.#baseRowCount + this.#liveDeltaTotal;
            this.#queryMs = typeof msg.queryMs === 'number' ? msg.queryMs : null;
            this.#awaitingTicket = false;
            this.#emitStats('live');
            this.#installDatasource(ws);
          } else if (msg.type === 'error') {
            this.#receivedReady = true;
            this.#baseRowCount = 0;
            this.#rowCount = 0;
            this.#awaitingTicket = false;
            this.#gridApi.setGridOption('datasource', {
              getRows: (p) => p.successCallback([], 0),
            });
            this.#emitStats('error', msg.message || 'Query error');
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

      if (op === OP_UPSERT && this.#schemaBytes) {
        const payload = bytes.subarray(1);
        const table = tableFromIPC([this.#schemaBytes, payload]);
        const newRows = materializeRows(table, this.#colMeta);
        if (newRows.length > 0) {
          this.#liveRows = [...newRows.reverse(), ...this.#liveRows].slice(0, MAX_LIVE_OVERLAY);
          this.#liveDeltaTotal += newRows.length;
          this.#liveTicks += newRows.length;
          this.#rowCount = this.#baseRowCount + this.#liveDeltaTotal;
          this.#emitStats('live');
          this.#gridApi.refreshInfiniteCache();
        }
        return;
      }

      if (op === OP_REMOVE && this.#schemaBytes) {
        const payload = bytes.subarray(1);
        const table = tableFromIPC([this.#schemaBytes, payload]);
        const remRows = materializeRows(table, this.#colMeta);
        if (remRows.length > 0) {
          const idCol = this.getAttribute('row-id') ?? 'id';
          const remIds = new Set(remRows.map((r) => String(r[idCol])));
          this.#liveRows = this.#liveRows.filter((r) => !remIds.has(String(r[idCol])));
          this.#liveDeltaTotal = Math.max(0, this.#liveDeltaTotal - remRows.length);
          this.#rowCount = this.#baseRowCount + this.#liveDeltaTotal;
          this.#emitStats('live');
          this.#gridApi.refreshInfiniteCache();
        }
        return;
      }

      if (op === OP_PAGE && bytes.length >= 5 && this.#schemaBytes) {
        const reqId = new DataView(data, 1, 4).getUint32(0, true);
        const pending = this.#pendingPages.get(reqId);
        if (!pending) return;
        this.#pendingPages.delete(reqId);

        const total = this.#baseRowCount + this.#liveRows.length;
        const payload = bytes.subarray(5);
        if (payload.length === 0) {
          pending.success(pending.prefix, total);
          return;
        }
        const table = tableFromIPC([this.#schemaBytes, payload]);
        const rows = materializeRows(table, this.#colMeta);
        const combined = pending.prefix.length > 0 ? pending.prefix.concat(rows) : rows;
        pending.success(combined, total);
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
