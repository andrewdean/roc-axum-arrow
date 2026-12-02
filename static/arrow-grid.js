import { tableFromIPC } from 'https://cdn.jsdelivr.net/npm/apache-arrow@18/+esm';
import { AllCommunityModule, ModuleRegistry, createGrid } from 'https://cdn.jsdelivr.net/npm/ag-grid-community@33/+esm';

ModuleRegistry.registerModules([AllCommunityModule]);

const OP_SCHEMA = 0x00;
const OP_ADD    = 0x01;
const OP_UPSERT = 0x02;
const OP_REMOVE = 0x03;

const INT_FMT = new Intl.NumberFormat('en-US');
const USD_FMT = new Intl.NumberFormat('en-US', {
  style: 'currency',
  currency: 'USD',
  minimumFractionDigits: 2,
  maximumFractionDigits: 4,
});

function normalizeRow(row) {
  const raw = row.toJSON();
  for (const key of Object.keys(raw)) {
    const val = raw[key];
    if (typeof val === 'bigint') {
      raw[key] =
        val >= BigInt(Number.MIN_SAFE_INTEGER) && val <= BigInt(Number.MAX_SAFE_INTEGER)
          ? Number(val)
          : val.toString();
    }
  }
  return raw;
}

function columnDefForField(field) {
  const name = field.name;
  const headerName = name
    .split('_')
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join(' ');

  const base = {
    field: name,
    headerName,
    sortable: true,
    comparator: () => 0,
    flex: 1,
    minWidth: 130,
  };

  if (name === 'instrument_id') {
    return {
      ...base,
      filter: 'agNumberColumnFilter',
      cellClass: 'mono-cell',
      maxWidth: 170,
    };
  }
  if (name === 'share_class') {
    return {
      ...base,
      filter: 'agTextColumnFilter',
      maxWidth: 160,
    };
  }
  if (name === 'voting_rights') {
    return {
      ...base,
      filter: 'agTextColumnFilter',
      maxWidth: 150,
      valueFormatter: (p) => (p.value ? 'Yes' : 'No'),
    };
  }
  if (name === 'par_value') {
    return {
      ...base,
      filter: 'agNumberColumnFilter',
      type: 'rightAligned',
      cellClass: 'mono-cell',
      valueFormatter: (p) => (typeof p.value === 'number' ? USD_FMT.format(p.value) : ''),
    };
  }
  if (name === 'shares_outstanding') {
    return {
      ...base,
      filter: 'agNumberColumnFilter',
      type: 'rightAligned',
      cellClass: 'mono-cell',
      valueFormatter: (p) => (typeof p.value === 'number' ? INT_FMT.format(p.value) : p.value ?? ''),
    };
  }
  return { ...base, filter: true };
}

class ArrowGrid extends HTMLElement {
  static observedAttributes = ['ticket'];

  #mountEl = null;
  #gridApi = null;
  #ws = null;
  #schemaBytes = null;
  #schemaKey = '';
  #queryTimer = null;
  #rowCount = 0;

  get ticket() {
    return this.getAttribute('ticket') ?? '';
  }

  set ticket(v) {
    if (v) {
      this.setAttribute('ticket', v);
    } else {
      this.removeAttribute('ticket');
    }
  }

  connectedCallback() {
    if (this.#gridApi) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#gridApi = createGrid(this.#mountEl, {
      theme: 'legacy',
      getRowId: (p) => String(p.data[this.getAttribute('row-id') ?? 'instrument_id']),
      rowSelection: { mode: 'singleRow', enableClickSelection: true },
      asyncTransactionWaitMillis: 30,
      animateRows: false,
      defaultColDef: { resizable: true },

      onRowSelected: (e) => {
        if (!e.node.isSelected()) return;
        this.dispatchEvent(new CustomEvent('grid-row-selected', {
          bubbles: true,
          detail: { rowId: e.node.id },
        }));
      },

      onSortChanged: () => this.#scheduleQueryChange(),
      onFilterChanged: () => this.#scheduleQueryChange(),
    });

    const initialTicket = this.getAttribute('ticket');
    if (initialTicket) {
      this.#connect(initialTicket);
    }
  }

  #scheduleQueryChange() {
    clearTimeout(this.#queryTimer);
    this.#queryTimer = setTimeout(() => {
      if (!this.#gridApi) return;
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
    }, 150);
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (name === 'ticket' && oldVal !== newVal && this.#gridApi) {
      this.#gridApi.setGridOption('rowData', []);
      this.#schemaBytes = null;
      this.#rowCount = 0;
      this.#emitStats('streaming');
      this.#connect(newVal);
    }
  }

  #emitStats(status) {
    this.dispatchEvent(new CustomEvent('grid-stats', {
      bubbles: true,
      detail: { rowCount: this.#rowCount, status },
    }));
  }

  #connect(ticket) {
    this.#ws?.close();
    this.#ws = null;
    if (!ticket) return;

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const wsUrl = `${proto}//${location.host}${wsPath}?ticket=${encodeURIComponent(ticket)}`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;

    ws.onerror = () => {
      if (this.#ws === ws) this.#emitStats('error');
    };

    ws.onmessage = ({ data }) => {
      if (this.#ws !== ws || !this.#gridApi) return;
      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;

      const op = bytes[0];
      const payload = bytes.subarray(1);

      if (op === OP_SCHEMA) {
        this.#schemaBytes = payload;
        const emptyTable = tableFromIPC(payload);
        const fields = emptyTable.schema.fields;
        const nextKey = fields.map((f) => f.name).join(',');
        if (nextKey !== this.#schemaKey) {
          this.#schemaKey = nextKey;
          this.#gridApi.setGridOption('columnDefs', fields.map(columnDefForField));
        }
        this.#emitStats('live');
        return;
      }

      if (!this.#schemaBytes) return;

      const table = tableFromIPC([this.#schemaBytes, payload]);
      const rows = table.toArray().map(normalizeRow);
      const idCol = this.getAttribute('row-id') ?? 'instrument_id';

      if (op === OP_ADD) {
        this.#rowCount += rows.length;
        this.#gridApi.applyTransactionAsync({ add: rows });
      } else if (op === OP_UPSERT) {
        const add = [];
        const update = [];
        for (const r of rows) {
          if (this.#gridApi.getRowNode(String(r[idCol]))) {
            update.push(r);
          } else {
            add.push(r);
          }
        }
        this.#rowCount += add.length;
        this.#gridApi.applyTransactionAsync({ add, update });
      } else if (op === OP_REMOVE) {
        this.#rowCount = Math.max(0, this.#rowCount - rows.length);
        this.#gridApi.applyTransactionAsync({ remove: rows });
      }
      this.#emitStats('live');
    };
  }

  disconnectedCallback() {
    clearTimeout(this.#queryTimer);
    this.#ws?.close();
    this.#ws = null;
    this.#gridApi?.destroy();
    this.#gridApi = null;
    this.#schemaBytes = null;
    this.#schemaKey = '';
  }
}

if (!customElements.get('arrow-grid')) {
  customElements.define('arrow-grid', ArrowGrid);
}
