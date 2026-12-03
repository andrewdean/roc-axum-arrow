#!/usr/bin/env node
// Repeatable, zero-dependency DESIGN.md Section 8 concurrent load & data-plane benchmark.
// Works on Linux x86_64 (AMD/Intel), Linux ARM64, and macOS against either the full 10M-row
// trades dataset or synthetic CI fixtures.

import http from 'node:http';
import fs from 'node:fs';
import { spawn, execSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';

const BIN = process.env.BENCH_BIN || './data-explorer';
const DATA_DIR = process.env.DATA_DIR || process.cwd();
const HTTP_PORT = Number(process.env.BENCH_HTTP_PORT || 3149);
const BASE_URL = `http://127.0.0.1:${HTTP_PORT}`;
const WS_BASE = `ws://127.0.0.1:${HTTP_PORT}`;
const LABEL = process.env.BENCH_LABEL || `${process.platform}-${process.arch}`;
const CP_WORKERS = Number(process.env.LOAD_CP_WORKERS || 64);
const CP_REQS_PER_WORKER = Number(process.env.LOAD_CP_REQS || 60);

const agent = new http.Agent({ keepAlive: true, maxSockets: 128 });

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function httpReq(url, method = 'GET', body = null, headers = {}, useAgent = true) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    const req = http.request(
      {
        hostname: u.hostname,
        port: u.port,
        path: u.pathname + u.search,
        method,
        headers,
        agent: useAgent ? agent : false,
      },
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

async function waitHealth(timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const r = await httpReq(`${BASE_URL}/healthz`, 'GET', null, {}, false);
      if (r.status === 200) return;
    } catch {}
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${BASE_URL}/healthz`);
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

async function openSessionSse(bootQuery = '') {
  const home = await httpReq(`${BASE_URL}/`);
  const sidMatch = home.body.match(/\/session\/(s_[0-9a-f]+)\/stream/);
  if (!sidMatch) throw new Error('Failed to extract session ID from /');
  const sid = sidMatch[1];

  const u = new URL(`${BASE_URL}/session/${sid}/stream${bootQuery}`);
  const sseRes = await new Promise((resolve, reject) => {
    const req = http.request(
      { hostname: u.hostname, port: u.port, path: u.pathname + u.search, method: 'GET', agent: false },
      resolve
    );
    req.on('error', reject);
    req.end();
  });

  const state = { buf: '', events: 0 };
  sseRes.on('data', (c) => {
    const s = c.toString();
    state.buf += s;
    const matches = s.match(/event: datastar-patch-elements/g);
    if (matches) state.events += matches.length;
  });

  await sleep(120);
  return { sid, sseRes, state };
}

function extractGridTicket(buf) {
  const gridMatches = [...buf.matchAll(/<arrow-grid[^>]*ticket="([^"]+)"/g)];
  if (gridMatches.length) return gridMatches[gridMatches.length - 1][1];
  const anyMatches = [...buf.matchAll(/ticket="([^"]+)"/g)];
  if (anyMatches.length) return anyMatches[anyMatches.length - 1][1];
  return null;
}

async function mintTicket(actions, bootQuery = '') {
  const { sid, sseRes, state } = await openSessionSse(bootQuery);
  try {
    for (const [path, payload] of actions) {
      state.buf = '';
      const res = await httpReq(
        `${BASE_URL}/session/${sid}/action/${path}`,
        'POST',
        JSON.stringify(payload),
        { 'Content-Type': 'application/json' }
      );
      if (res.status !== 204) {
        throw new Error(`Action ${path} failed with HTTP ${res.status}`);
      }
      const deadline = Date.now() + 2000;
      while (!extractGridTicket(state.buf) && Date.now() < deadline) {
        await sleep(15);
      }
    }
    const ticket = extractGridTicket(state.buf);
    if (!ticket) {
      throw new Error(`No ticket minted after ${JSON.stringify(actions)} (boot=${bootQuery})`);
    }
    return { sid, ticket };
  } finally {
    sseRes.destroy();
  }
}

async function wsReady(wsUrl) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    const timer = setTimeout(() => {
      ws.close();
      reject(new Error(`WS timeout: ${wsUrl}`));
    }, 60000);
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
          const wallMs = performance.now() - t0;
          clearTimeout(timer);
          ws.close();
          resolve({ ...msg, wallMs });
        }
      }
    };
  });
}

async function wsStreamAll(wsUrl, expectedBatchFrames) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const ws = new WebSocket(wsUrl);
    ws.binaryType = 'arraybuffer';
    let bytes = 0;
    let batchFrames = 0;
    const timer = setTimeout(() => {
      ws.close();
      reject(new Error(`WS stream timeout after ${batchFrames}/${expectedBatchFrames} batches: ${wsUrl}`));
    }, 60000);
    ws.onerror = (e) => {
      clearTimeout(timer);
      reject(new Error(`WS stream error: ${e.message || 'unknown'}`));
    };
    ws.onmessage = (ev) => {
      if (ev.data instanceof ArrayBuffer) {
        const view = new Uint8Array(ev.data);
        bytes += ev.data.byteLength;
        if (view[0] === 0x01) {
          batchFrames++;
          if (batchFrames >= expectedBatchFrames) {
            const wallMs = performance.now() - t0;
            clearTimeout(timer);
            ws.close();
            resolve({ bytes, frames: batchFrames, wallMs });
          }
        }
      }
    };
  });
}

function rawWsUpgradeStatus(path, extraHeaders = {}) {
  return new Promise((resolve, reject) => {
    const u = new URL(`${BASE_URL}${path}`);
    const req = http.request({
      hostname: u.hostname,
      port: u.port,
      path: u.pathname + u.search,
      method: 'GET',
      agent: false,
      headers: {
        Connection: 'Upgrade',
        Upgrade: 'websocket',
        'Sec-WebSocket-Version': '13',
        'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==',
        Host: `127.0.0.1:${HTTP_PORT}`,
        ...extraHeaders,
      },
    });
    req.on('response', (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode));
    });
    req.on('upgrade', (_res, socket) => {
      socket.destroy();
      resolve(101);
    });
    req.on('error', reject);
    req.end();
  });
}

async function main() {
  if (!fs.existsSync(BIN)) {
    throw new Error(`Binary not found: ${BIN} (run \`mise run build\` first)`);
  }
  const proc = spawn(BIN, [], {
    env: {
      ...process.env,
      BIND_ADDR: `127.0.0.1:${HTTP_PORT}`,
      DATA_DIR,
    },
    stdio: 'ignore',
  });

  try {
    await waitHealth();

    // 1. Control Plane Throughput (default: 64 workers x 60 POSTs = 3,840 POSTs)
    const cpSessions = [];
    for (let i = 0; i < CP_WORKERS; i++) {
      const home = await httpReq(`${BASE_URL}/`);
      cpSessions.push(home.body.match(/\/session\/(s_[0-9a-f]+)\/stream/)[1]);
    }
    await Promise.all(
      cpSessions.map((sid) =>
        httpReq(`${BASE_URL}/session/${sid}/action/init`, 'POST', '{}', { 'Content-Type': 'application/json' })
      )
    );
    const cpLat = [];
    let cpErrors = 0;
    const cpT0 = performance.now();
    await Promise.all(
      cpSessions.map(async (sid, w) => {
        for (let i = 0; i < CP_REQS_PER_WORKER; i++) {
          const t0 = performance.now();
          const val = (i + w) % 2 === 0 ? 'COMMON' : 'PREFERRED';
          const res = await httpReq(
            `${BASE_URL}/session/${sid}/action/set-filter`,
            'POST',
            JSON.stringify({ filterKey: 'share_class', filterVal: val }),
            { 'Content-Type': 'application/json' }
          );
          cpLat.push(performance.now() - t0);
          if (res.status !== 204) cpErrors++;
        }
      })
    );
    const cpSec = (performance.now() - cpT0) / 1000;
    cpLat.sort((a, b) => a - b);
    const cpRps = Math.round((CP_WORKERS * CP_REQS_PER_WORKER) / cpSec);

    // 2. Same-Session Concurrent Actions (10 concurrent POSTs on 1 session)
    const sameSess = await openSessionSse('');
    sameSess.state.buf = '';
    const sameResults = await Promise.all(
      Array.from({ length: 10 }, (_, idx) =>
        httpReq(
          `${BASE_URL}/session/${sameSess.sid}/action/select-row`,
          'POST',
          JSON.stringify({ selectedRow: String(1000001 + idx) }),
          { 'Content-Type': 'application/json' }
        )
      )
    );
    await sleep(150);
    const sameOk = sameResults.filter((r) => r.status === 204).length;
    const seenSelected = Array.from({ length: 10 }, (_, idx) =>
      sameSess.state.buf.includes(String(1000001 + idx))
    ).filter(Boolean).length;
    sameSess.sseRes.destroy();

    // 3. Pre-Upgrade Invalid Ticket Flood (300x 401) & Origin CSRF Guard
    const floodT0 = performance.now();
    const floodStatuses = await Promise.all(
      Array.from({ length: 300 }, (_, i) => rawWsUpgradeStatus(`/ws/flight?ticket=forged.${i}&mode=paged`))
    );
    const floodMs = performance.now() - floodT0;
    const flood401 = floodStatuses.filter((s) => s === 401).length;

    const csrfPost = await httpReq(
      `${BASE_URL}/session/${cpSessions[0]}/action/set-filter`,
      'POST',
      JSON.stringify({ filterKey: 'share_class', filterVal: 'COMMON' }),
      { 'Content-Type': 'application/json', Origin: 'https://evil.example' }
    );
    const csrfWs = await rawWsUpgradeStatus('/ws/flight?ticket=forged.csrf&mode=paged', {
      Origin: 'https://evil.example',
    });
    const badExport = await httpReq(`${BASE_URL}/export?ticket=tampered.sig&format=csv`);

    // 4. Cold Load (16-way Thundering Herd, single deduplicated parse)
    const { ticket: tradesAllTicket } = await mintTicket([], '?view=trades&row_limit=all');
    const herdT0 = performance.now();
    const herdRes = await Promise.all(
      Array.from({ length: 16 }, () =>
        wsReady(`${WS_BASE}/ws/flight?ticket=${encodeURIComponent(tradesAllTicket)}&mode=paged`)
      )
    );
    const herdMs = performance.now() - herdT0;
    const herdRows = Number(herdRes[0].totalRows);

    // 5. Concurrent Zero-Copy Arrow Streaming (16 x min(250k, herdRows) in 16k chunks)
    const streamRowsPerWorker = Math.min(250_000, herdRows);
    const expectedBatches = Math.max(1, Math.ceil(streamRowsPerWorker / 16_384));
    const { ticket: stream250kTicket } = await mintTicket(
      [
        ['set-filter', { filterKey: 'row_limit', filterVal: '250000' }],
        ['set-filter', { filterKey: 'chunk_size', filterVal: '16384' }],
      ],
      '?view=trades'
    );
    const streamT0 = performance.now();
    const streamRes = await Promise.all(
      Array.from({ length: 16 }, () =>
        wsStreamAll(`${WS_BASE}/ws/flight?ticket=${encodeURIComponent(stream250kTicket)}&mode=stream`, expectedBatches)
      )
    );
    const streamSec = (performance.now() - streamT0) / 1000;
    const totalStreamBytes = streamRes.reduce((acc, r) => acc + r.bytes, 0);
    const totalStreamRows = 16 * streamRowsPerWorker;
    const streamMRowsPerSec = totalStreamRows / 1e6 / streamSec;
    const streamGbPerSec = totalStreamBytes / (1024 * 1024 * 1024) / streamSec;

    // 6. Concurrent Filtered Scans (16 distinct compiled predicates x herdRows)
    const scanCombos = [
      ['AAPL', 'BUY', 'IEX'], ['AAPL', 'SELL', 'IEX'],
      ['MSFT', 'BUY', 'IEX'], ['MSFT', 'SELL', 'IEX'],
      ['NVDA', 'BUY', 'IEX'], ['NVDA', 'SELL', 'IEX'],
      ['GOOG', 'BUY', 'IEX'], ['GOOG', 'SELL', 'IEX'],
      ['AMZN', 'BUY', 'IEX'], ['AMZN', 'SELL', 'IEX'],
      ['META', 'BUY', 'IEX'], ['META', 'SELL', 'IEX'],
      ['TSLA', 'BUY', 'IEX'], ['TSLA', 'SELL', 'IEX'],
      ['BRK', 'BUY', 'IEX'], ['BRK', 'SELL', 'IEX'],
    ];
    const filterTickets = await Promise.all(
      scanCombos.map(([sym, side, venue]) =>
        mintTicket([], `?view=trades&symbol=${sym}&side=${side}&venue=${venue}&row_limit=all`).then((r) => r.ticket)
      )
    );
    const scanT0 = performance.now();
    const scanRes = await Promise.all(
      filterTickets.map((t) => wsReady(`${WS_BASE}/ws/flight?ticket=${encodeURIComponent(t)}&mode=paged`))
    );
    const scanWallMs = performance.now() - scanT0;
    const scannedBRowsPerSec = (16 * herdRows) / 1e9 / (scanWallMs / 1000);
    const scanSampleMatch = scanRes[0].totalRows;

    // 7. Parallel Sorts (`mode=paged`) + QueryCache Hit
    const { ticket: sortIdDescTicket } = await mintTicket(
      [['query-changed', { gridQuery: { sort: [{ col: 'trade_id', dir: 'desc' }], filter: {} } }]],
      '?view=trades&row_limit=all'
    );
    const sortIdDesc = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sortIdDescTicket)}&mode=paged`
    );

    const { ticket: sortSymTicket } = await mintTicket(
      [['query-changed', { gridQuery: { sort: [{ col: 'symbol', dir: 'asc' }], filter: {} } }]],
      '?view=trades&row_limit=all'
    );
    const sortSym = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sortSymTicket)}&mode=paged`
    );

    const { ticket: sortPrice250kTicket } = await mintTicket(
      [['query-changed', { gridQuery: { sort: [{ col: 'price', dir: 'desc' }], filter: {} } }]],
      '?view=trades&row_limit=250000'
    );
    const sortPrice250k = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sortPrice250kTicket)}&mode=paged`
    );

    const { ticket: sortPriceAllTicket } = await mintTicket(
      [['query-changed', { gridQuery: { sort: [{ col: 'price', dir: 'desc' }], filter: {} } }]],
      '?view=trades&row_limit=all'
    );
    const sortPriceAll = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sortPriceAllTicket)}&mode=paged`
    );
    const sortPriceAllCached = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(sortPriceAllTicket)}&mode=paged`
    );

    // 8. Group-By Aggregations (`mode=aggregate`)
    const aggAll = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(tradesAllTicket)}&mode=aggregate&group_by=venue&value_col=quantity`
    );
    const { ticket: buyIexTicket } = await mintTicket([], '?view=trades&side=BUY&venue=IEX&row_limit=all');
    const aggBuyIex = await wsReady(
      `${WS_BASE}/ws/flight?ticket=${encodeURIComponent(buyIexTicket)}&mode=aggregate&group_by=symbol&value_col=quantity`
    );

    const rssMb = getRssMb(proc.pid);

    // Hard correctness assertions so CI fails on regressions
    if (cpErrors !== 0) throw new Error(`Control plane errors: ${cpErrors}`);
    if (sameOk !== 10 || seenSelected !== 10) {
      throw new Error(`Same-session lost updates: ok=${sameOk}/10 sse=${seenSelected}/10`);
    }
    if (flood401 !== 300 || csrfPost.status !== 403 || csrfWs !== 403 || badExport.status !== 401) {
      throw new Error(
        `Security guard mismatch: flood401=${flood401}/300 csrfPost=${csrfPost.status} csrfWs=${csrfWs} badExport=${badExport.status}`
      );
    }

    console.log(`\n=== DESIGN.md Section 8 Concurrent Load Benchmark (${LABEL}) ===`);
    console.log(`control_plane_rps=${cpRps} p50_ms=${percentile(cpLat, 50).toFixed(2)} p99_ms=${percentile(cpLat, 99).toFixed(2)} errors=${cpErrors}`);
    console.log(`same_session_concurrent=ok:${sameOk}/10 sse_seen:${seenSelected}/10`);
    console.log(`invalid_ticket_flood=${flood401}/300_401 wall_ms=${floodMs.toFixed(1)} csrf_post=${csrfPost.status} csrf_ws=${csrfWs} bad_export=${badExport.status}`);
    console.log(`cold_load_16way_herd_ms=${herdMs.toFixed(1)} rows=${herdRows}`);
    console.log(`concurrent_stream_16x_mrows_s=${streamMRowsPerSec.toFixed(2)} gb_s=${streamGbPerSec.toFixed(2)} wall_ms=${(streamSec * 1000).toFixed(1)} bytes=${totalStreamBytes}`);
    console.log(`concurrent_scan_16x_wall_ms=${scanWallMs.toFixed(1)} brows_s=${scannedBRowsPerSec.toFixed(2)} sample_matches=${scanSampleMatch}`);
    console.log(`sort_trade_id_desc_query_ms=${Number(sortIdDesc.queryMs).toFixed(2)} wall_ms=${sortIdDesc.wallMs.toFixed(2)}`);
    console.log(`sort_symbol_asc_query_ms=${Number(sortSym.queryMs).toFixed(2)} wall_ms=${sortSym.wallMs.toFixed(2)}`);
    console.log(`sort_price_desc_250k_query_ms=${Number(sortPrice250k.queryMs).toFixed(2)} wall_ms=${sortPrice250k.wallMs.toFixed(2)}`);
    console.log(`sort_price_desc_all_query_ms=${Number(sortPriceAll.queryMs).toFixed(2)} wall_ms=${sortPriceAll.wallMs.toFixed(2)}`);
    console.log(`sort_price_desc_cached_query_ms=${Number(sortPriceAllCached.queryMs).toFixed(2)} wall_ms=${sortPriceAllCached.wallMs.toFixed(2)}`);
    console.log(`agg_all_query_ms=${Number(aggAll.queryMs).toFixed(2)} wall_ms=${aggAll.wallMs.toFixed(2)} rows=${aggAll.totalRows}`);
    console.log(`agg_buy_iex_query_ms=${Number(aggBuyIex.queryMs).toFixed(2)} wall_ms=${aggBuyIex.wallMs.toFixed(2)} rows=${aggBuyIex.totalRows}`);
    console.log(`host_rss_mb=${rssMb}`);
  } finally {
    agent.destroy();
    try {
      proc.kill('SIGTERM');
    } catch {}
    await sleep(300);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
