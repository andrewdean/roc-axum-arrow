import React, { useState } from '/vendor/react.mjs';
import { createRoot } from '/vendor/react-dom-client.mjs';
import { tableFromIPC } from '/vendor/apache-arrow.mjs';

const h = React.createElement;
const OP_SCHEMA = 0x00;
const OP_ADD    = 0x01;
const OP_UPSERT = 0x02;

const COMPACT_FMT = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 2 });
const INT_FMT = new Intl.NumberFormat('en-US');

const BAR_COLORS = [
  '#0969da',
  '#1a7f37',
  '#8250df',
  '#bf8700',
  '#cf222e',
  '#0e8a9c',
  '#6e7781',
];

function formatMetric(v, useCompact) {
  if (typeof v !== 'number' || Number.isNaN(v)) return '0';
  return useCompact && Math.abs(v) >= 10_000 ? COMPACT_FMT.format(v) : INT_FMT.format(Math.round(v));
}

function ChartIsland({
  title,
  valueLabel,
  hasValueMetric,
  bars,
  totalRows,
  queryMs,
  status,
  live,
  liveTicks,
  activeValue,
  onSelectBar,
}) {
  // Local React state inside the Light-DOM island: survives Datastar SSE morphs on <arrow-chart>.
  const [metric, setMetric] = useState('count');
  const effectiveMetric = hasValueMetric ? metric : 'count';

  const maxVal = bars.reduce((acc, b) => {
    const v = effectiveMetric === 'total' ? b.total : b.count;
    return v > acc ? v : acc;
  }, 0);

  const metricSum = bars.reduce((acc, b) => acc + (effectiveMetric === 'total' ? b.total : b.count), 0);

  return h(
    'div',
    { className: 'chart-card' },
    h(
      'div',
      { className: 'chart-header' },
      h(
        'div',
        { className: 'chart-title-wrap' },
        h('h2', { className: 'chart-title' }, title || 'Distribution'),
        h(
          'span',
          { className: live ? 'chart-badge chart-badge-live' : 'chart-badge' },
          live ? `● LIVE CDC (${INT_FMT.format(liveTicks)} ticks) · React 19` : 'React 19 Island · Light DOM'
        )
      ),
      h(
        'div',
        { className: 'chart-controls' },
        hasValueMetric &&
          h(
            'div',
            { className: 'chart-metric-toggle', role: 'group', 'aria-label': 'Chart metric' },
            h(
              'button',
              {
                type: 'button',
                className: effectiveMetric === 'count' ? 'chart-toggle-btn active' : 'chart-toggle-btn',
                'aria-pressed': String(effectiveMetric === 'count'),
                onClick: () => setMetric('count'),
              },
              'Row Count'
            ),
            h(
              'button',
              {
                type: 'button',
                className: effectiveMetric === 'total' ? 'chart-toggle-btn active' : 'chart-toggle-btn',
                'aria-pressed': String(effectiveMetric === 'total'),
                onClick: () => setMetric('total'),
              },
              valueLabel || 'Total'
            )
          ),
        h(
          'span',
          { className: 'chart-meta' },
          status === 'loading'
            ? 'Aggregating…'
            : `${INT_FMT.format(totalRows)} rows${typeof queryMs === 'number' ? ` · ${queryMs < 1 ? '<1' : Math.round(queryMs)} ms` : ''}`
        )
      )
    ),
    bars.length === 0
      ? h(
          'div',
          { className: 'chart-empty' },
          status === 'loading' ? 'Loading Arrow IPC summary…' : 'No matching rows for current table filters.'
        )
      : h(
          'div',
          { className: 'chart-bars', role: 'list', 'aria-label': title || 'Chart bars' },
          bars.map((bar, idx) => {
            const val = effectiveMetric === 'total' ? bar.total : bar.count;
            const widthPct = maxVal > 0 ? Math.max(2, (val / maxVal) * 100) : 0;
            const sharePct = metricSum > 0 ? ((val / metricSum) * 100).toFixed(1) : '0.0';
            const isSelected = activeValue && activeValue.toLowerCase() === bar.group.toLowerCase();
            const color = BAR_COLORS[idx % BAR_COLORS.length];

            return h(
              'button',
              {
                key: bar.group,
                type: 'button',
                role: 'listitem',
                className: isSelected ? 'chart-bar-row selected' : 'chart-bar-row',
                title: `Click to ${isSelected ? 'clear' : 'filter by'} ${bar.group}`,
                onClick: () => onSelectBar(bar.group, isSelected),
              },
              h('span', { className: 'chart-bar-label' }, bar.group),
              h(
                'span',
                { className: 'chart-bar-track', 'aria-hidden': 'true' },
                h('span', {
                  className: 'chart-bar-fill',
                  style: { width: `${widthPct}%`, backgroundColor: color },
                })
              ),
              h(
                'span',
                { className: 'chart-bar-value' },
                `${formatMetric(val, true)} (${sharePct}%)`
              )
            );
          })
        )
  );
}

class ArrowChart extends HTMLElement {
  static observedAttributes = [
    'ticket',
    'group-by',
    'value-col',
    'chart-title',
    'value-label',
    'active-value',
    'live',
  ];

  #mountEl = null;
  #root = null;
  #ws = null;
  #schemaBytes = null;
  #bars = [];
  #totalRows = 0;
  #queryMs = null;
  #liveTicks = 0;
  #status = 'loading';
  #lastQueryKey = '';

  connectedCallback() {
    if (this.#root) return;
    this.#mountEl = this.firstElementChild;
    if (!this.#mountEl) return;

    this.#root = createRoot(this.#mountEl);
    this.#render();
    this.#syncConnection();
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (oldVal === newVal || !this.#root) return;
    if (name === 'ticket' || name === 'group-by' || name === 'value-col' || name === 'live') {
      this.#syncConnection();
    } else {
      this.#render();
    }
  }

  #syncConnection() {
    const ticket = this.getAttribute('ticket') ?? '';
    const groupBy = this.getAttribute('group-by') ?? '';
    const valueCol = this.getAttribute('value-col') ?? '';
    const live = this.getAttribute('live') === 'true';
    if (!ticket || !groupBy) return;

    const queryKey = `${ticket}|${groupBy}|${valueCol}|${live}`;
    if (queryKey === this.#lastQueryKey) return;
    this.#lastQueryKey = queryKey;

    this.#ws?.close();
    this.#ws = null;
    this.#schemaBytes = null;
    this.#liveTicks = 0;
    this.#status = 'loading';
    this.#render();

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsPath = this.getAttribute('ws-url') ?? '/ws/flight';
    const params = new URLSearchParams({
      ticket,
      mode: 'aggregate',
      group_by: groupBy,
    });
    if (valueCol) params.set('value_col', valueCol);
    if (live) params.set('live', 'true');

    const ws = new WebSocket(`${proto}//${location.host}${wsPath}?${params.toString()}`);
    ws.binaryType = 'arraybuffer';
    this.#ws = ws;

    let nextBars = [];
    let gotReady = false;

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
      if (this.#ws !== ws || !this.#root) return;

      if (typeof data === 'string') {
        try {
          const msg = JSON.parse(data);
          if (msg.type === 'ready') {
            gotReady = true;
            this.#bars = nextBars;
            this.#totalRows = msg.totalRows ?? 0;
            this.#queryMs = typeof msg.queryMs === 'number' ? msg.queryMs : null;
            this.#status = 'live';
            this.#render();
          } else if (msg.type === 'tick') {
            this.#bars = nextBars;
            this.#totalRows = msg.totalRows ?? this.#totalRows;
            this.#liveTicks = msg.liveTicks ?? this.#liveTicks;
            this.#status = 'live';
            this.#render();
          }
        } catch {
          // ignore malformed control frames
        }
        return;
      }

      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;
      const op = bytes[0];
      const payload = bytes.subarray(1);

      if (op === OP_SCHEMA) {
        this.#schemaBytes = payload;
        nextBars = [];
        return;
      }

      if ((op === OP_ADD || op === OP_UPSERT) && this.#schemaBytes) {
        const table = tableFromIPC([this.#schemaBytes, payload]);
        const groupCol = table.getChildAt(0);
        const countCol = table.getChildAt(1);
        const totalCol = table.getChildAt(2);
        const parsed = [];
        for (let i = 0; i < table.numRows; i++) {
          const rawCount = countCol.get(i);
          parsed.push({
            group: String(groupCol.get(i) ?? '(null)'),
            count: typeof rawCount === 'bigint' ? Number(rawCount) : Number(rawCount ?? 0),
            total: Number(totalCol.get(i) ?? 0),
          });
        }
        nextBars = parsed;
      }
    };
  }

  #handleBarSelect = (groupName, wasSelected) => {
    const filterKey = this.getAttribute('filter-key') ?? '';
    if (!filterKey) return;
    this.dispatchEvent(
      new CustomEvent('chart-slice-selected', {
        bubbles: true,
        detail: {
          filterKey,
          filterVal: wasSelected ? 'all' : groupName,
        },
      })
    );
  };

  #render() {
    if (!this.#root) return;
    const valueCol = this.getAttribute('value-col') ?? '';
    this.#root.render(
      h(ChartIsland, {
        title: this.getAttribute('chart-title') ?? 'Distribution',
        valueLabel: this.getAttribute('value-label') ?? 'Total',
        hasValueMetric: Boolean(valueCol),
        bars: this.#bars,
        totalRows: this.#totalRows,
        queryMs: this.#queryMs,
        status: this.#status,
        live: this.getAttribute('live') === 'true',
        liveTicks: this.#liveTicks,
        activeValue: this.getAttribute('active-value') ?? '',
        onSelectBar: this.#handleBarSelect,
      })
    );
  }

  disconnectedCallback() {
    this.#ws?.close();
    this.#ws = null;
    this.#root?.unmount();
    this.#root = null;
    this.#schemaBytes = null;
    this.#lastQueryKey = '';
  }
}

if (!customElements.get('arrow-chart')) {
  customElements.define('arrow-chart', ArrowChart);
}
