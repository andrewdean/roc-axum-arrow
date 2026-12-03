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

function sortBars(bars, sortMode, metric) {
  const list = bars.slice();
  const valOf = (b) => (metric === 'total' ? b.total : b.count);
  if (sortMode === 'val_asc') {
    list.sort((a, b) => valOf(a) - valOf(b) || a.group.localeCompare(b.group));
  } else if (sortMode === 'label_asc') {
    list.sort((a, b) => a.group.localeCompare(b.group));
  } else {
    list.sort((a, b) => valOf(b) - valOf(a) || a.group.localeCompare(b.group));
  }
  return list;
}

function ScatterView({
  title,
  bars,
  hasValueMetric,
  valueLabel,
  effectiveMetric,
  metricSum,
  activeValue,
  onSelectBar,
}) {
  const [hoveredGroup, setHoveredGroup] = useState(null);

  const W = 640;
  const H = 205;
  const PAD = { top: 18, right: 24, bottom: 34, left: 56 };
  const plotW = W - PAD.left - PAD.right;
  const plotH = H - PAD.top - PAD.bottom;

  const xValues = bars.map((b, i) => (hasValueMetric ? b.count : i + 1));
  const yValues = bars.map((b) => (hasValueMetric ? b.total : b.count));
  const maxX = Math.max(1, ...xValues);
  const maxY = Math.max(1, ...yValues);
  const minX = hasValueMetric ? Math.min(0, ...xValues) : 0;
  const minY = Math.min(0, ...yValues);
  const spanX = Math.max(1, maxX - minX);
  const spanY = Math.max(1, maxY - minY);

  const xLabel = hasValueMetric ? 'Row Count' : 'Rank';
  const yLabel = hasValueMetric ? (valueLabel || 'Total') : 'Row Count';

  const points = bars.map((bar, idx) => {
    const xv = xValues[idx];
    const yv = yValues[idx];
    const cx = PAD.left + ((xv - minX) / spanX) * plotW;
    const cy = PAD.top + plotH - ((yv - minY) / spanY) * plotH;
    const metricVal = effectiveMetric === 'total' ? bar.total : bar.count;
    const share = metricSum > 0 ? metricVal / metricSum : 0;
    const r = Math.max(5, Math.min(18, 5 + Math.sqrt(share) * 14));
    const isSelected = activeValue && activeValue.toLowerCase() === bar.group.toLowerCase();
    return {
      bar,
      idx,
      cx,
      cy,
      r,
      sharePct: (share * 100).toFixed(1),
      color: BAR_COLORS[idx % BAR_COLORS.length],
      isSelected,
    };
  });

  const activePoint =
    points.find((p) => p.bar.group === hoveredGroup) ||
    points.find((p) => p.isSelected) ||
    points[0];

  const yTicks = [0, 0.5, 1].map((t) => ({
    y: PAD.top + plotH - t * plotH,
    label: formatMetric(minY + t * spanY, true),
  }));
  const xTicks = [0, 0.5, 1].map((t) => ({
    x: PAD.left + t * plotW,
    label: formatMetric(minX + t * spanX, true),
  }));

  return h(
    'figure',
    { className: 'chart-scatter-figure' },
    h(
      'svg',
      {
        className: 'chart-scatter-svg',
        viewBox: `0 0 ${W} ${H}`,
        role: 'img',
        'aria-label': `${title || 'Distribution'} scatter plot of ${xLabel} versus ${yLabel}`,
      },
      h('title', null, `${title || 'Distribution'}: ${xLabel} vs. ${yLabel}`),
      // Horizontal gridlines & Y ticks
      yTicks.map((tk, i) =>
        h(
          'g',
          { key: `yt-${i}` },
          h('line', {
            x1: PAD.left,
            y1: tk.y,
            x2: W - PAD.right,
            y2: tk.y,
            className: 'chart-grid-line',
          }),
          h(
            'text',
            {
              x: PAD.left - 8,
              y: tk.y + 4,
              textAnchor: 'end',
              className: 'chart-axis-text',
            },
            tk.label
          )
        )
      ),
      // Vertical gridlines & X ticks
      xTicks.map((tk, i) =>
        h(
          'g',
          { key: `xt-${i}` },
          h('line', {
            x1: tk.x,
            y1: PAD.top,
            x2: tk.x,
            y2: PAD.top + plotH,
            className: 'chart-grid-line',
          }),
          h(
            'text',
            {
              x: tk.x,
              y: H - 14,
              textAnchor: 'middle',
              className: 'chart-axis-text',
            },
            tk.label
          )
        )
      ),
      // Axis captions
      h(
        'text',
        {
          x: PAD.left + plotW / 2,
          y: H - 2,
          textAnchor: 'middle',
          className: 'chart-axis-caption',
        },
        xLabel
      ),
      h(
        'text',
        {
          x: 12,
          y: PAD.top + plotH / 2,
          textAnchor: 'middle',
          transform: `rotate(-90 12 ${PAD.top + plotH / 2})`,
          className: 'chart-axis-caption',
        },
        yLabel
      ),
      // Interactive scatter bubbles
      points.map((pt) => {
        const isHot = hoveredGroup === pt.bar.group || pt.isSelected;
        return h(
          'g',
          {
            key: pt.bar.group,
            className: isHot ? 'chart-scatter-point active' : 'chart-scatter-point',
            role: 'button',
            tabIndex: 0,
            'aria-label': `${pt.bar.group}: ${formatMetric(pt.bar.count, false)} rows${hasValueMetric ? `, ${yLabel} ${formatMetric(pt.bar.total, true)}` : ''} (${pt.sharePct}%)`,
            onMouseEnter: () => setHoveredGroup(pt.bar.group),
            onMouseLeave: () => setHoveredGroup(null),
            onFocus: () => setHoveredGroup(pt.bar.group),
            onBlur: () => setHoveredGroup(null),
            onClick: () => onSelectBar(pt.bar.group, pt.isSelected),
            onKeyDown: (e) => {
              if (e.key === 'Enter') onSelectBar(pt.bar.group, pt.isSelected);
              if (e.key === ' ') e.preventDefault();
            },
            onKeyUp: (e) => {
              if (e.key === ' ') onSelectBar(pt.bar.group, pt.isSelected);
            },
          },
          h('circle', {
            cx: pt.cx,
            cy: pt.cy,
            r: pt.r,
            fill: pt.color,
            fillOpacity: isHot ? 0.92 : 0.72,
            stroke: pt.isSelected ? 'var(--text)' : pt.color,
            strokeWidth: pt.isSelected ? 2.5 : 1.2,
          }),
          h(
            'text',
            {
              x: pt.cx,
              y: pt.cy - pt.r - 4,
              textAnchor: 'middle',
              className: 'chart-point-label',
            },
            pt.bar.group.length > 14 ? `${pt.bar.group.slice(0, 12)}…` : pt.bar.group
          )
        );
      })
    ),
    h(
      'figcaption',
      { className: 'chart-scatter-caption' },
      activePoint
        ? `${activePoint.bar.group} · Count: ${formatMetric(activePoint.bar.count, false)}${hasValueMetric ? ` · ${yLabel}: ${formatMetric(activePoint.bar.total, true)}` : ''} · Share: ${activePoint.sharePct}%`
        : `${bars.length} groups plotted`
    )
  );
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
  const [chartMode, setChartMode] = useState('hbar'); // 'hbar' | 'vbar' | 'scatter'
  const [sortMode, setSortMode] = useState('val_desc'); // 'val_desc' | 'val_asc' | 'label_asc'

  const effectiveMetric = hasValueMetric ? metric : 'count';
  const sortedBars = sortBars(bars, sortMode, effectiveMetric);

  const maxVal = sortedBars.reduce((acc, b) => {
    const v = effectiveMetric === 'total' ? b.total : b.count;
    return v > acc ? v : acc;
  }, 0);

  const metricSum = sortedBars.reduce((acc, b) => acc + (effectiveMetric === 'total' ? b.total : b.count), 0);

  const cycleSort = () => {
    setSortMode((prev) =>
      prev === 'val_desc' ? 'val_asc' : prev === 'val_asc' ? 'label_asc' : 'val_desc'
    );
  };
  const sortLabel =
    sortMode === 'val_desc' ? 'Sort: Value ↓' : sortMode === 'val_asc' ? 'Sort: Value ↑' : 'Sort: A–Z';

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
        h(
          'div',
          { className: 'chart-metric-toggle', role: 'group', 'aria-label': 'Chart view mode' },
          [
            ['hbar', 'Bars'],
            ['vbar', 'Columns'],
            ['scatter', 'Scatter'],
          ].map(([modeId, modeLabel]) =>
            h(
              'button',
              {
                key: modeId,
                type: 'button',
                'data-chart-mode': modeId,
                className: chartMode === modeId ? 'chart-toggle-btn active' : 'chart-toggle-btn',
                'aria-pressed': String(chartMode === modeId),
                onClick: () => setChartMode(modeId),
              },
              modeLabel
            )
          )
        ),
        chartMode !== 'scatter' &&
          h(
            'button',
            {
              type: 'button',
              className: 'chart-sort-btn',
              'data-chart-sort': sortMode,
              onClick: cycleSort,
              title: 'Cycle sort order (Value descending, Value ascending, Label A–Z)',
            },
            sortLabel
          ),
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
    sortedBars.length === 0
      ? h(
          'div',
          { className: 'chart-empty' },
          status === 'loading' ? 'Loading Arrow IPC summary…' : 'No matching rows for current table filters.'
        )
      : chartMode === 'scatter'
        ? h(ScatterView, {
            title,
            bars: sortedBars,
            hasValueMetric,
            valueLabel,
            effectiveMetric,
            metricSum,
            activeValue,
            onSelectBar,
          })
        : chartMode === 'vbar'
          ? h(
              'div',
              { className: 'chart-columns', role: 'list', 'aria-label': `${title || 'Chart'} vertical columns` },
              sortedBars.map((bar, idx) => {
                const val = effectiveMetric === 'total' ? bar.total : bar.count;
                const heightPct = maxVal > 0 ? Math.max(4, (val / maxVal) * 100) : 0;
                const sharePct = metricSum > 0 ? ((val / metricSum) * 100).toFixed(1) : '0.0';
                const isSelected = activeValue && activeValue.toLowerCase() === bar.group.toLowerCase();
                const color = BAR_COLORS[idx % BAR_COLORS.length];

                return h(
                  'button',
                  {
                    key: bar.group,
                    type: 'button',
                    role: 'listitem',
                    className: isSelected ? 'chart-col-item selected' : 'chart-col-item',
                    title: `${bar.group}: ${formatMetric(val, false)} (${sharePct}%) — Click to ${isSelected ? 'clear' : 'filter'}`,
                    onClick: () => onSelectBar(bar.group, isSelected),
                  },
                  h('span', { className: 'chart-col-val' }, formatMetric(val, true)),
                  h(
                    'span',
                    { className: 'chart-col-track', 'aria-hidden': 'true' },
                    h('span', {
                      className: 'chart-col-fill',
                      style: { height: `${heightPct}%`, backgroundColor: color },
                    })
                  ),
                  h('span', { className: 'chart-col-label' }, bar.group),
                  h('span', { className: 'chart-col-share' }, `${sharePct}%`)
                );
              })
            )
          : h(
              'div',
              { className: 'chart-bars', role: 'list', 'aria-label': title || 'Chart bars' },
              sortedBars.map((bar, idx) => {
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
