#!/usr/bin/env node
// Repeatable, zero-dependency benchmark harness for roc-axum-arrow (`mise run bench`).
// Measures Control Plane RPS, 10M-row Arrow WS paging/summary/aggregate latencies,
// DataFusion SQL Workbench join latency, and process RSS in either Embedded or Arrow Flight mode.

import http from 'node:http';
import fs from 'node:fs';
import { spawn, execSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';

const BENCH_MODE = (process.env.BENCH_MODE || 'flight').toLowerCase();
const FLIGHT_PORT = Number(process.env.BENCH_FLIGHT_PORT || 8829);
const HTTP_PORT = Number(process.env.BENCH_HTTP_PORT || 3039);
const BASE_URL = process.env.BASE_URL || `http://127.0.0.1:${HTTP_PORT}`;
const WS_BASE = BASE_URL.replace(/^http/, 'ws');

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function httpReq(url, method = 'GET', body = null, headers = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const req = http.request(
      { hostname: u.hostname, port: u.port, path: u.pathname + u.search, method, headers },
      (res) => {
        const chunks = [];
        res.on('data', (c) => chunks.push(c));
        res.on('end', () =>
          resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString() })
        );
      }
    );
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

async function waitHealth(baseUrl, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await httpReq(`${baseUrl}/healthz`);
      if (r.status === 200) return;
    } catch {}
    await sleep(150);
  }
  throw new Error(`Timed out waiting for ${baseUrl}/healthz`);
}

function getRssMb(pid) {
  try {
    const kb = Number(execSync(`ps -o rss= -p ${pid}`).toString().trim());
    return Number.isFinite(kb) ? (kb / 1024).toFixed(1) : 'n/a';
  } catch {
    return 'n/a';
  }
}

function percentile(sorted, p) {
  if (!sorted.length) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

async function openSessionAndMintTicket(baseUrl, actions) {
  const home = await httpReq(`${baseUrl}/`);
  const sidMatch = home.body.match(/\/session\/(s_[0-9a-f]+)\/stream/);
  if (!sidMatch) throw new Error('Failed to extract session ID from /');
  const sid = sidMatch[1];

  const u = new URL(`${baseUrl}/session/${sid}/stream`);
  const sseRes = await new Promise((resolve, reject) => {
    const req = http.request({ hostname: u.hostname, port: u.port, path: u.pathname, method: 'GET' }, resolve);
    req.on('error', reject);
    req.end();
  });
  let buf = '';
  sseRes.on('data', (c) => (buf += c.toString()));
  await sleep(200);

  for (const [path, payload] of actions) {
    buf = '';
    await httpReq(`${baseUrl}/session/${sid}/action/${path}`, 'POST', JSON.stringify(payload), {
      'Content-Type': 'application/json',
    });
    await sleep(200);
  }

  const matches = [...buf.matchAll(/ticket="([^"]+)"/g)];
  sseRes.destroy();
  if (!matches.length) throw new Error(`No ticket minted after actions ${JSON.stringify(actions)}`);
  return { sid, ticket: matches[matches.length - 1][1] };
}

async function benchWs(wsUrl, sendOnReady = null) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    let readyInfo = null;
    let pageT0 = 0;

    const timer = setTimeout(() => {
      ws.close();
      reject(new Error(`WS timeout on ${wsUrl}`));
    }, 30000);

    ws.onerror = (e) => {
      clearTimeout(timer);
      reject(new Error(`WS error: ${e.message || 'unknown'}`));
    };

    ws.onmessage = (ev) => {
      if (typeof ev.data === 'string') {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'error') {
          clearTimeout(timer);
          ws.close();
          reject(new Error(`WS server error: ${msg.message}`));
          return;
        }
        if (msg.type === 'ready') {
          readyInfo = { ...msg, wallMs: performance.now() - t0 };
          if (sendOnReady) {
            pageT0 = performance.now();
            ws.send(JSON.stringify(sendOnReady));
          } else {
            clearTimeout(timer);
            ws.close();
            resolve({ ready: readyInfo, pageMs: null });
          }
        }
      } else if (readyInfo && sendOnReady) {
        const view = new Uint8Array(ev.data);
        if (view[0] === 0x04) {
          const pageMs = performance.now() - pageT0;
          clearTimeout(timer);
          ws.close();
          resolve({ ready: readyInfo, pageMs });
        }
      }
    };
  });
}

async function benchControlPlane(baseUrl, workers = 32, reqsPerWorker = 40) {
  const sessions = [];
  for (let i = 0; i < workers; i++) {
    const home = await httpReq(`${baseUrl}/`);
    const sid = home.body.match(/\/session\/(s_[0-9a-f]+)\/stream/)[1];
    sessions.push(sid);
  }
  // Warm up each session
  await Promise.all(
    sessions.map((sid) =>
      httpReq(`${baseUrl}/session/${sid}/action/init`, 'POST', '{}', { 'Content-Type': 'application/json' })
    )
  );

  const latencies = [];
  let errors = 0;
  const tStart = performance.now();
  await Promise.all(
    sessions.map(async (sid, w) => {
      for (let i = 0; i < reqsPerWorker; i++) {
        const t0 = performance.now();
        const val = (i + w) % 2 === 0 ? 'COMMON' : 'PREFERRED';
        const res = await httpReq(
          `${baseUrl}/session/${sid}/action/set-filter`,
          'POST',
          JSON.stringify({ filterKey: 'share_class', filterVal: val }),
          { 'Content-Type': 'application/json' }
        );
        latencies.push(performance.now() - t0);
        if (res.status !== 204) errors++;
      }
    })
  );
  const elapsedSec = (performance.now() - tStart) / 1000;
  latencies.sort((a, b) => a - b);
  return {
    total: workers * reqsPerWorker,
    rps: Math.round((workers * reqsPerWorker) / elapsedSec),
    p50: percentile(latencies, 50).toFixed(2),
    p99: percentile(latencies, 99).toFixed(2),
    errors,
  };
}

async function main() {
  const procs = [];
  let hostProc = null;
  let flightProc = null;
  const external = Boolean(process.env.BASE_URL);

  try {
    if (!external) {
      if (!fs.existsSync('./data-explorer')) {
        throw new Error('./data-explorer not found; run `mise run build` first');
      }
      const env = { ...process.env, BIND_ADDR: `127.0.0.1:${HTTP_PORT}` };
      const flightBin = fs.existsSync('./target/release/flight-server')
        ? './target/release/flight-server'
        : './flight-server/target/release/flight-server';
      if (BENCH_MODE === 'flight' && fs.existsSync(flightBin)) {
        flightProc = spawn(flightBin, [], {
          env: { ...process.env, FLIGHT_BIND_ADDR: `127.0.0.1:${FLIGHT_PORT}` },
          stdio: 'ignore',
        });
        procs.push(flightProc);
        await sleep(500);
        env.FLIGHT_ADDR = `http://127.0.0.1:${FLIGHT_PORT}`;
      }
      hostProc = spawn('./data-explorer', [], { env, stdio: 'ignore' });
      procs.push(hostProc);
      await waitHealth(BASE_URL);
    }

    const modeLabel = flightProc ? 'Arrow Flight Pushdown' : external ? 'External Target' : 'Embedded DataFusion';
    console.log(`\n=== roc-axum-arrow Benchmark (${modeLabel} @ ${BASE_URL}) ===\n`);

    // 1. Control Plane throughput
    const cp = await benchControlPlane(BASE_URL, 32, 40);

    // 2. Trades 10M (All): paged + deep scroll + summary + aggregate
    const { ticket: tradesTicket } = await openSessionAndMintTicket(BASE_URL, [
      ['switch-view', { view: 'trades' }],
      ['set-filter', { filterKey: 'row_limit', filterVal: 'all' }],
    ]);
    const tradesPaged = await benchWs(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(tradesTicket)}&mode=paged`,
      { reqId: 1, start: 37500, end: 38000 }
    );
    const tradesSummary = await benchWs(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(tradesTicket)}&mode=summary&price_col=price&value_col=quantity`
    );
    const tradesAgg = await benchWs(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(tradesTicket)}&mode=aggregate&group_by=venue&value_col=quantity`
    );

    // 3. SQL Workbench: default Venue VWAP Join across 10M trades x venues (grid + chart)
    const { ticket: sqlTicket } = await openSessionAndMintTicket(BASE_URL, [
      ['switch-view', { view: 'sql' }],
    ]);
    const sqlPaged = await benchWs(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sqlTicket)}&mode=paged`,
      { reqId: 1, start: 0, end: 50 }
    );
    const sqlChart = await benchWs(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sqlTicket)}&mode=aggregate&group_by=venue_name&value_col=trades`
    );

    // 4. Stateless REST SQL API (`POST /api/query` JSON & zero-copy Arrow IPC)
    const restSqlBody = JSON.stringify({
      sql: 'SELECT v.venue_name, COUNT(*) AS trades, SUM(t.quantity) AS volume FROM trades t JOIN venues v ON t.venue = v.venue GROUP BY v.venue_name ORDER BY trades DESC',
    });
    const tJson0 = performance.now();
    const restJson = await httpReq(`${BASE_URL}/api/query?role=admin&format=json`, 'POST', restSqlBody, {
      'Content-Type': 'application/json',
    });
    const restJsonMs = performance.now() - tJson0;
    const tArrow0 = performance.now();
    const restArrow = await httpReq(`${BASE_URL}/api/query?role=admin&format=arrow`, 'POST', restSqlBody, {
      'Content-Type': 'application/json',
    });
    const restArrowMs = performance.now() - tArrow0;

    const hostRss = hostProc ? `${getRssMb(hostProc.pid)} MB` : 'n/a';
    const flightRss = flightProc ? `${getRssMb(flightProc.pid)} MB` : 'n/a';

    console.log('| Benchmark | Result |');
    console.log('| :--- | :--- |');
    console.log(`| **Control Plane (${cp.total} POSTs, 32 workers)** | **${cp.rps.toLocaleString()} RPS** (p50=${cp.p50} ms, p99=${cp.p99} ms, errors=${cp.errors}) |`);
    console.log(`| **Trades 10M \`mode=paged\` handshake** | **${tradesPaged.ready.wallMs.toFixed(1)} ms** (${Number(tradesPaged.ready.totalRows).toLocaleString()} rows) |`);
    console.log(`| **Trades 10M deep-scroll \`page\` (rows 37,500..38,000)** | **${tradesPaged.pageMs.toFixed(1)} ms** (500 rows) |`);
    console.log(`| **Trades 10M \`mode=summary\` (VWAP + Notional)** | **${tradesSummary.ready.wallMs.toFixed(1)} ms** (${tradesSummary.ready.engine || 'DataFusion'}) |`);
    console.log(`| **Trades 10M \`mode=aggregate\` (GROUP BY venue)** | **${tradesAgg.ready.wallMs.toFixed(1)} ms** |`);
    console.log(`| **SQL Workbench 10M Venue VWAP Join (Grid + Chart)** | **${sqlPaged.ready.wallMs.toFixed(1)} ms** grid / **${sqlChart.ready.wallMs.toFixed(1)} ms** chart (${sqlPaged.ready.totalRows} rows) |`);
    console.log(`| **REST \`POST /api/query\` (10M Join: JSON / Arrow IPC)** | **${restJsonMs.toFixed(1)} ms** JSON (HTTP ${restJson.status}) / **${restArrowMs.toFixed(1)} ms** Arrow IPC (HTTP ${restArrow.status}) |`);
    console.log(`| **Host RSS (\`data-explorer\`)** | **${hostRss}** (Flight server RSS: ${flightRss}) |`);
    console.log('');
  } finally {
    for (const p of procs.reverse()) {
      try {
        p.kill('SIGTERM');
      } catch {}
    }
    await sleep(300);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
