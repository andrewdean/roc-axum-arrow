import { tableFromIPC } from '/vendor/apache-arrow.mjs';

const OP_SCHEMA = 0x00;
const OP_ADD    = 0x01;

const INT_FMT = new Intl.NumberFormat('en-US');
const COMPACT_FMT = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 2 });
const USD_FMT = new Intl.NumberFormat('en-US', {
  style: 'currency',
  currency: 'USD',
  minimumFractionDigits: 2,
  maximumFractionDigits: 2,
});
const COMPACT_USD_FMT = new Intl.NumberFormat('en-US', {
  style: 'currency',
  currency: 'USD',
  notation: 'compact',
  maximumFractionDigits: 2,
});

function fmtNum(v, fmt) {
  if (typeof v !== 'number' || Number.isNaN(v)) return '—';
  if (fmt === 'usd') return Math.abs(v) >= 1_000_000 ? COMPACT_USD_FMT.format(v) : USD_FMT.format(v);
  if (fmt === 'compact') return Math.abs(v) >= 10_000 ? COMPACT_FMT.format(v) : INT_FMT.format(Math.round(v));
  return INT_FMT.format(Math.round(v));
}

/**
 * 3rd Light-DOM island: `<arrow-kpi>`
 * Subscribes to the same Roc TEA Model transition via `subscriptions : Model -> List(Sub)`,
 * fetches a 1-row Arrow IPC summary computed by Apache DataFusion (`mode=summary`),
 * and renders KPI / VWAP / Notional cards plus ticket-authenticated CSV & Parquet export links.
 */
class ArrowKpi extends HTMLElement {
  static observedAttributes = [
    'ticket',
    'price-col',
    'value-col',
    'value-label',
    'price-label',
    'can-export',
    'cls-hidden',
  ];

  #mountEl = null;
  #ws = null;
  #schemaBytes = null;
  #lastKey = '';
  #metrics = null;
  #queryMs = null;
  #engine = 'DataFusion';
  #status = 'loading';

  connectedCallback() {
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;
    this.#render();
    this.#syncConnection();
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (oldVal === newVal || !this.#mountEl) return;
    if (name === 'ticket' || name === 'price-col' || name === 'value-col') {
      this.#syncConnection();
    } else {
      this.#render();
    }
  }

  #syncConnection() {
    const ticket = this.getAttribute('ticket') ?? '';
    const priceCol = this.getAttribute('price-col') ?? '';
    const valueCol = this.getAttribute('value-col') ?? '';
    if (!ticket) return;

    const key = `${ticket}|${priceCol}|${valueCol}`;
    if (key === this.#lastKey) return;
    this.#lastKey = key;

    this.#ws?.close();
    this.#ws = null;
    this.#schemaBytes = null;
    this.#status = 'loading';
    this.#render();

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const params = new URLSearchParams({ ticket, mode: 'summary' });
    if (priceCol) params.set('price_col', priceCol);
    if (valueCol) params.set('value_col', valueCol);

    const ws = new WebSocket(`${proto}//${location.host}${wsPath}?${params.toString()}`);
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;

    let gotReady = false;
    let nextMetrics = null;

    ws.onerror = () => {
      if (this.#ws === ws) {
        this.#status = 'error';
        this.#render();
      }
    };

    ws.onclose = () => {
      if (this.#ws === ws && !gotReady) {
        this.dispatchEvent(new CustomEvent('ticket-expired', { bubbles: true }));
      }
    };

    ws.onmessage = ({ data }) => {
      if (this.#ws !== ws || !this.#mountEl) return;

      if (typeof data === 'string') {
        try {
          const msg = JSON.parse(data);
          if (msg.type === 'ready') {
            gotReady = true;
            this.#metrics = nextMetrics;
            this.#queryMs = typeof msg.queryMs === 'number' ? msg.queryMs : null;
            this.#engine = msg.engine || 'DataFusion';
            this.#status = 'live';
            this.#render();
          }
        } catch {
          // ignore
        }
        return;
      }

      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;
      const op = bytes[0];
      const payload = bytes.subarray(1);

      if (op === OP_SCHEMA) {
        this.#schemaBytes = payload;
        return;
      }

      if (op === OP_ADD && this.#schemaBytes) {
        const table = tableFromIPC([this.#schemaBytes, payload]);
        if (table.numRows > 0) {
          const rc = table.getChildAt(0).get(0);
          nextMetrics = {
            rowCount: typeof rc === 'bigint' ? Number(rc) : Number(rc ?? 0),
            totalQty: Number(table.getChildAt(1).get(0) ?? 0),
            avgVal: Number(table.getChildAt(2).get(0) ?? 0),
            minVal: Number(table.getChildAt(3).get(0) ?? 0),
            maxVal: Number(table.getChildAt(4).get(0) ?? 0),
            vwap: Number(table.getChildAt(5).get(0) ?? 0),
            notional: Number(table.getChildAt(6).get(0) ?? 0),
          };
        }
      }
    };
  }

  #render() {
    if (!this.#mountEl) return;
    const ticket = this.getAttribute('ticket') ?? '';
    const priceCol = this.getAttribute('price-col') ?? '';
    const valueCol = this.getAttribute('value-col') ?? '';
    const valueLabel = this.getAttribute('value-label') || 'Total';
    const priceLabel = this.getAttribute('price-label') || 'Price';
    const m = this.#metrics;

    const cards = [];
    cards.push({
      label: 'Matched Rows',
      value: m ? INT_FMT.format(m.rowCount) : '…',
    });

    if (valueCol) {
      cards.push({
        label: valueLabel,
        value: m ? fmtNum(m.totalQty, 'compact') : '…',
      });
    }

    if (priceCol && valueCol) {
      cards.push({
        label: 'VWAP',
        value: m && m.vwap > 0 ? USD_FMT.format(m.vwap) : '—',
      });
      cards.push({
        label: 'Total Notional',
        value: m && m.notional > 0 ? fmtNum(m.notional, 'usd') : '—',
      });
      cards.push({
        label: `${priceLabel} Range`,
        value: m && m.rowCount > 0 ? `${USD_FMT.format(m.minVal)} – ${USD_FMT.format(m.maxVal)}` : '—',
      });
    } else if (valueCol) {
      cards.push({
        label: `Avg ${valueLabel}`,
        value: m ? fmtNum(m.avgVal, 'compact') : '…',
      });
      cards.push({
        label: 'Range',
        value: m && m.rowCount > 0 ? `${fmtNum(m.minVal, 'compact')} – ${fmtNum(m.maxVal, 'compact')}` : '—',
      });
    }

    const timing =
      typeof this.#queryMs === 'number'
        ? `${this.#queryMs < 1 ? '<1' : Math.round(this.#queryMs)} ms`
        : this.#status === 'loading'
          ? 'Computing…'
          : '';

    const csvHref = ticket ? `/export?ticket=${encodeURIComponent(ticket)}&format=csv` : '#';
    const pqHref = ticket ? `/export?ticket=${encodeURIComponent(ticket)}&format=parquet` : '#';
    const arrowHref = ticket ? `/export?ticket=${encodeURIComponent(ticket)}&format=arrow` : '#';

    this.#mountEl.replaceChildren();

    const strip = document.createElement('div');
    strip.className = 'kpi-strip';

    const grid = document.createElement('div');
    grid.className = 'kpi-cards';
    for (const c of cards) {
      const card = document.createElement('div');
      card.className = 'kpi-card';
      const lbl = document.createElement('span');
      lbl.className = 'kpi-label';
      lbl.textContent = c.label;
      const val = document.createElement('strong');
      val.className = 'kpi-value';
      val.textContent = c.value;
      card.append(lbl, val);
      grid.append(card);
    }

    const meta = document.createElement('div');
    meta.className = 'kpi-actions';

    const badge = document.createElement('span');
    badge.className = 'kpi-engine-badge';
    badge.textContent = timing ? `${this.#engine} · ${timing}` : this.#engine;
    meta.append(badge);

    const clsHidden = (this.getAttribute('cls-hidden') ?? '').trim();
    if (clsHidden) {
      const clsBadge = document.createElement('span');
      clsBadge.className = 'cls-badge';
      clsBadge.title = 'Hidden by AWS Cedar Column-Level Security (Action::ViewColumn)';
      clsBadge.textContent = `CLS: ${clsHidden} hidden`;
      meta.append(clsBadge);
    }

    const canExport = this.getAttribute('can-export') !== 'false';
    if (ticket && canExport) {
      const csvA = document.createElement('a');
      csvA.className = 'export-link';
      csvA.href = csvHref;
      csvA.download = '';
      csvA.textContent = 'Export CSV';

      const pqA = document.createElement('a');
      pqA.className = 'export-link';
      pqA.href = pqHref;
      pqA.download = '';
      pqA.textContent = 'Export Parquet';

      const arrowA = document.createElement('a');
      arrowA.className = 'export-link';
      arrowA.href = arrowHref;
      arrowA.download = '';
      arrowA.textContent = 'Export Arrow';

      meta.append(csvA, pqA, arrowA);
    } else if (ticket && !canExport) {
      const denied = document.createElement('span');
      denied.className = 'export-denied-badge';
      denied.title = 'Denied by AWS Cedar policy (Action::Export)';
      denied.textContent = 'Export Denied (Cedar)';
      meta.append(denied);
    }

    strip.append(grid, meta);
    this.#mountEl.append(strip);
  }

  disconnectedCallback() {
    this.#ws?.close();
    this.#ws = null;
    this.#schemaBytes = null;
    this.#lastKey = '';
  }
}

if (!customElements.get('arrow-kpi')) {
  customElements.define('arrow-kpi', ArrowKpi);
}
