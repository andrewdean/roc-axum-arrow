// Automated Playwright E2E smoke test for roc-axum-arrow.
// Run with: BASE_URL=http://127.0.0.1:3000 node tests/e2e/smoke.spec.mjs
// Optional: CEDAR_POLICY_FILE=/tmp/test.cedar to also test live Cedar hot-reload with zero restart.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { chromium } from 'playwright';

const BASE_URL = process.env.BASE_URL || 'http://127.0.0.1:3000';
const CEDAR_POLICY_FILE = process.env.CEDAR_POLICY_FILE || '';

async function run() {
  const browser = await chromium.launch({ headless: true });
  const context = await browser.newContext();
  const page = await context.newPage();

  const consoleErrors = [];
  const externalRequests = [];
  page.on('console', (msg) => {
    if (msg.type() === 'error') consoleErrors.push(msg.text());
  });
  page.on('request', (req) => {
    const url = req.url();
    if (!url.startsWith(BASE_URL) && !url.startsWith('ws://') && !url.startsWith('wss://') && !url.startsWith('data:')) {
      externalRequests.push(url);
    }
  });

  // 1. Air-gapped initial Equities load across all 3 Light-DOM islands
  await page.goto(BASE_URL, { waitUntil: 'domcontentloaded' });
  await page.waitForFunction(() => {
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    const chart = document.querySelector('#live-chart')?.textContent || '';
    return kpi.includes('255') && chart.includes('255 rows');
  }, { timeout: 15000 });

  const dataInit = await page.getAttribute('body', 'data-init');
  assert.match(dataInit || '', /\/session\/s_[0-9a-f]{32}\/stream/, 'expected minted per-tab session ID');

  // 2. Filter Preferred -> all 3 islands sync to 6 rows & URL updates
  await page.getByRole('button', { name: 'Preferred' }).click();
  await page.waitForFunction(() => {
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    const chart = document.querySelector('#live-chart')?.textContent || '';
    return kpi.includes('6') && chart.includes('6 rows');
  }, { timeout: 10000 });
  assert.equal(new URL(page.url()).search, '?share_class=preferred');

  // 3. Clear Filters -> resets back to 255 rows & URL /
  await page.getByRole('button', { name: 'Clear Filters' }).click();
  await page.waitForFunction(() => {
    return (document.querySelector('#live-chart')?.textContent || '').includes('255 rows');
  }, { timeout: 10000 });

  // 4. AWS Cedar RBAC + Row-Level Security: EMEA Desk on Accounts restricts to EUR + GBP (7 rows),
  //    CANNOT be cleared by Clear Filters, and permits Export CSV (7 EUR/GBP rows).
  await page.getByRole('tab', { name: /Accounts/ }).click();
  await page.waitForFunction(() => (document.querySelector('#live-chart')?.textContent || '').includes('14 rows'), { timeout: 10000 });
  await page.getByRole('button', { name: 'EMEA Desk' }).click();
  await page.waitForFunction(() => {
    const header = document.querySelector('#app-header')?.textContent || '';
    const chart = document.querySelector('#live-chart')?.textContent || '';
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    return header.includes('RLS: currency IN (EUR, GBP)') && chart.includes('7 rows') && kpi.includes('Export CSV');
  }, { timeout: 10000 });
  await page.getByRole('button', { name: 'Clear Filters' }).click();
  await page.waitForTimeout(300);
  const chartAfterClear = await page.locator('#live-chart').textContent();
  assert.ok(chartAfterClear?.includes('7 rows'), `RLS must remain enforced after Clear Filters, got: ${chartAfterClear}`);

  const acctExportHref = await page.locator('#live-kpi a.export-link').first().getAttribute('href');
  assert.ok(acctExportHref, 'expected Export CSV link for EMEA Desk on Accounts');
  const acctExportRes = await page.request.get(`${BASE_URL}${acctExportHref}`);
  assert.equal(acctExportRes.status(), 200);
  const acctCsvLines = (await acctExportRes.text()).trim().split('\n');
  assert.equal(acctCsvLines.length - 1, 7, 'expected 7 EMEA rows in exported CSV');
  assert.ok(!acctCsvLines[0].includes('external_account_number'), `Cedar CLS must strip external_account_number from EMEA Desk export, got header: ${acctCsvLines[0]}`);
  const acctKpiText = await page.locator('#live-kpi').textContent();
  assert.ok(acctKpiText?.includes('CLS: external_account_number hidden'), `Expected CLS badge for EMEA Desk Accounts, got: ${acctKpiText}`);

  // 5. Cedar Action UI Parity + HTTP 403 Enforcement on Trades & Venue Join:
  //    - EMEA Desk: Live Tape button is disabled (`Live Tape (Denied · Cedar)`).
  //    - IEX Trader: Live Tape enabled, Export shows `Export Denied (Cedar)`, direct /export -> HTTP 403!
  await page.getByRole('tab', { name: /Trades/ }).click();
  await page.waitForFunction(() => {
    const tb = document.querySelector('#toolbar')?.textContent || '';
    return tb.includes('Live Tape (Denied');
  }, { timeout: 10000 });
  assert.equal(await page.locator('#toolbar button.live-denied').isDisabled(), true, 'Live Tape button must be disabled for EMEA Desk');

  await page.getByRole('button', { name: 'IEX Trader' }).click();
  await page.waitForFunction(() => {
    const header = document.querySelector('#app-header')?.textContent || '';
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    const tb = document.querySelector('#toolbar')?.textContent || '';
    return header.includes('RLS: venue = IEX') && kpi.includes('Export Denied (Cedar)') && !tb.includes('Live Tape (Denied');
  }, { timeout: 10000 });
  assert.equal(await page.locator('#live-kpi a.export-link').count(), 0, 'Export links must not render when Cedar denies Export');

  const iexTicket = await page.locator('#live-grid').getAttribute('ticket');
  assert.ok(iexTicket, 'expected signed ticket on #live-grid');
  const deniedExportRes = await page.request.get(`${BASE_URL}/export?ticket=${encodeURIComponent(iexTicket)}&format=csv`);
  assert.equal(deniedExportRes.status(), 403, 'direct /export by IEX Trader on trades-10m must return HTTP 403 from Cedar');

  // 6. Joined DataFusion View (`trades-10m ⋈ venues-000`) under IEX Trader RLS + CLS
  await page.getByRole('tab', { name: /Venue Analytics/ }).click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    return grid.includes('Investors Exchange')
      && kpi.includes('Export Denied (Cedar)')
      && kpi.includes('CLS: fee_bps, lit_market hidden');
  }, { timeout: 15000 });
  const gridHeaders = await page.locator('#live-grid .ag-header-cell-text').allTextContents();
  assert.ok(!gridHeaders.includes('Fee (bps)') && !gridHeaders.includes('Lit'), `Cedar CLS must omit Fee (bps) & Lit columns for IEX Trader, got headers: ${gridHeaders.join(', ')}`);

  // 7. Optional live Cedar policy hot-reload check (zero restart, zero page reload)
  if (CEDAR_POLICY_FILE && fs.existsSync(CEDAR_POLICY_FILE)) {
    const origCedar = fs.readFileSync(CEDAR_POLICY_FILE, 'utf8');
    try {
      const grantedCedar = origCedar.replace(
        'action in [Action::"Query", Action::"LiveTape"],',
        'action in [Action::"Query", Action::"Export", Action::"LiveTape"],'
      );
      assert.notEqual(grantedCedar, origCedar, 'expected IEX Trader trades policy in CEDAR_POLICY_FILE');
      fs.writeFileSync(CEDAR_POLICY_FILE, grantedCedar, 'utf8');

      await page.waitForFunction(() => {
        const kpi = document.querySelector('#live-kpi')?.textContent || '';
        return kpi.includes('Export CSV') && !kpi.includes('Export Denied');
      }, undefined, { timeout: 10000 });

      const metricsAfterReload = await (await page.request.get(`${BASE_URL}/metrics`)).json();
      assert.ok(metricsAfterReload.cedar_reloads >= 1, `expected cedar_reloads >= 1, got ${metricsAfterReload.cedar_reloads}`);
    } finally {
      fs.writeFileSync(CEDAR_POLICY_FILE, origCedar, 'utf8');
    }
  }

  // 7b. Cedar-gated DataFusion SQL Workbench tab (with per-user Cedar RLS + CLS scoped views!):
  //     - Denied for IEX Trader (`SQL Workbench Denied by AWS Cedar`).
  //     - Permitted for EMEA Desk with scoped RLS+CLS views:
  //         * Default Venue VWAP Join shows ONLY NYSE & BATS (never IEX or NASDAQ).
  //         * `SELECT * FROM accounts LIMIT 5` returns ONLY EUR/GBP and omits `external_account_number`.
  //     - Permitted for Admin (unscoped): sees USD + EUR + GBP.
  await page.getByRole('tab', { name: /SQL Workbench/ }).click();
  await page.waitForFunction(() => {
    const tb = document.querySelector('#toolbar')?.textContent || '';
    return tb.includes('SQL Workbench Denied by AWS Cedar');
  }, undefined, { timeout: 10000 });

  await page.getByRole('button', { name: 'EMEA Desk' }).click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    return grid.includes('New York Stock Exchange')
      && grid.includes('Cboe BZX Equities')
      && !grid.includes('Investors Exchange')
      && !grid.includes('Nasdaq Global Select');
  }, undefined, { timeout: 15000 });

  // Wait for 4th Light-DOM island `<arrow-sql-editor>` (CodeMirror 6) + Cedar schema autocomplete
  await page.waitForFunction(() => {
    const ed = document.querySelector('#sql-editor');
    return Boolean(ed?.querySelector('.cm-editor .cm-content'))
      && (ed?.textContent || '').includes('Cedar Schema Autocomplete');
  }, undefined, { timeout: 10000 });

  // Verify syntax highlighting tokens rendered inside CodeMirror 6 SQL editor
  const sqlTokenCount = await page.locator('#sql-editor .sql-cm-editor-host .cm-line span').count();
  assert.ok(sqlTokenCount >= 3, `expected syntax-highlighted SQL tokens inside CodeMirror 6, got ${sqlTokenCount}`);

  await page.evaluate((sql) => {
    document.getElementById('sql-editor').value = sql;
  }, 'SELECT * FROM accounts LIMIT 10');
  await page.locator('#run-sql-btn').click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    return (grid.includes('EUR') || grid.includes('GBP')) && !grid.includes('USD');
  }, undefined, { timeout: 15000 });
  const sqlEmeaHeaders = await page.locator('#live-grid .ag-header-cell-text').allTextContents();
  assert.ok(
    !sqlEmeaHeaders.some((h) => h.toLowerCase().includes('external_account_number')),
    `Cedar CLS must strip external_account_number from EMEA Desk SQL Workbench view, got headers: ${sqlEmeaHeaders.join(', ')}`
  );

  // Verify Cedar CLS-scoped Schema Explorer drawer in <arrow-sql-editor>
  await page.locator('#sql-editor button[data-sql-action="schema"]').click();
  await page.waitForFunction(() => {
    const drawer = document.querySelector('#sql-editor .sql-schema-drawer');
    return drawer && !drawer.hidden && drawer.textContent.includes('accounts') && drawer.textContent.includes('currency_code');
  }, undefined, { timeout: 5000 });
  const emeaDrawerText = await page.locator('#sql-editor .sql-schema-drawer').textContent();
  assert.ok(!emeaDrawerText.includes('external_account_number'), 'Schema drawer must omit CLS-denied external_account_number for EMEA Desk');
  assert.ok(!emeaDrawerText.includes('audit_events'), 'Schema drawer must omit Admin-only audit_events for EMEA Desk');
  // Close Schema drawer
  await page.locator('#sql-editor button[data-sql-action="schema"]').click();

  // Explain Plan for EMEA Desk proves Cedar RLS pushdown & CLS column omission in BOTH
  // AG Grid AND the syntax-highlighted CodeMirror 6 DataFusion EXPLAIN Plan viewer!
  await page.locator('#explain-sql-btn').click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    const expPanel = document.querySelector('#sql-editor .sql-explain-panel');
    const expText = expPanel?.textContent || '';
    return grid.includes('logical_plan')
      && grid.includes('physical_plan')
      && grid.includes('currency_code')
      && expPanel && !expPanel.hidden
      && expText.includes('physical ops')
      && expText.includes('=== LOGICAL PLAN ===')
      && expText.includes('=== PHYSICAL PLAN ===')
      && expText.toLowerCase().includes('eur');
  }, undefined, { timeout: 15000 });
  const explainTokenCount = await page.locator('#sql-editor .sql-explain-cm-host .cm-line span').count();
  assert.ok(explainTokenCount >= 3, `expected syntax-highlighted DataFusion EXPLAIN tokens, got ${explainTokenCount}`);

  // Switch EXPLAIN viewer tab to Physical Plan only + test Wrap toggle
  await page.locator('#sql-editor .sql-explain-tabs button', { hasText: 'Physical Plan' }).click();
  await page.waitForFunction(() => {
    const txt = document.querySelector('#sql-editor .sql-explain-cm-host')?.textContent || '';
    return txt.includes('=== PHYSICAL PLAN ===') && !txt.includes('=== LOGICAL PLAN ===');
  }, undefined, { timeout: 5000 });
  await page.locator('#sql-editor button[data-plan-action="wrap"]').click();
  await page.waitForFunction(
    () => document.querySelector('#sql-editor .sql-explain-cm-host .cm-content')?.classList.contains('cm-lineWrapping') === true,
    undefined,
    { timeout: 5000 },
  );

  // Recent query history chip re-runs the previous query in 1 click (and hides EXPLAIN panel)
  await page.locator('#toolbar .history-chip').first().click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    const expPanel = document.querySelector('#sql-editor .sql-explain-panel');
    return (grid.includes('EUR') || grid.includes('GBP'))
      && !grid.includes('logical_plan')
      && (!expPanel || expPanel.hidden);
  }, undefined, { timeout: 15000 });

  await page.getByRole('button', { name: 'Admin' }).click();
  await page.evaluate((sql) => {
    document.getElementById('sql-editor').value = sql;
  }, 'SELECT currency_code, COUNT(*) AS cnt FROM accounts GROUP BY currency_code ORDER BY cnt DESC');
  // Verify Format SQL splits clauses onto clean indented multi-line SQL before executing
  await page.locator('#sql-editor button[data-sql-action="format"]').click();
  const formattedSql = await page.evaluate(() => document.getElementById('sql-editor').value);
  assert.ok(
    formattedSql.includes('\nFROM accounts\nGROUP BY') && formattedSql.includes('\nORDER BY'),
    `expected Format SQL to split clauses onto multiple lines, got: ${formattedSql}`,
  );
  await page.locator('#run-sql-btn').click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    const kpi = document.querySelector('#live-kpi')?.textContent || '';
    return grid.includes('USD') && grid.includes('EUR') && kpi.includes('Matched Rows');
  }, undefined, { timeout: 15000 });

  // Admin-only `Cedar Audit Log` SQL preset queries live in-memory `audit_events` virtual table!
  await page.getByRole('button', { name: 'Cedar Audit Log' }).click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    return grid.includes('allow_rls') || grid.includes('allow') || grid.includes('deny');
  }, undefined, { timeout: 15000 });

  // Cedar-scoped `Schema Catalog` preset queries DataFusion `information_schema.columns`
  await page.getByRole('button', { name: 'Schema Catalog' }).click();
  await page.waitForFunction(() => {
    const grid = document.querySelector('#live-grid')?.textContent || '';
    return grid.includes('accounts') && grid.includes('currency_code');
  }, undefined, { timeout: 15000 });

  // 7c. Cedar-gated `/audit/recent` & `/api/schema` JSON endpoints
  const auditAdmin = await page.request.get(`${BASE_URL}/audit/recent?role=admin&limit=20`);
  assert.equal(auditAdmin.status(), 200);
  const auditJson = await auditAdmin.json();
  assert.ok(Array.isArray(auditJson.events) && auditJson.events.length > 0, 'expected non-empty recent Cedar audit events');
  const auditEmea = await page.request.get(`${BASE_URL}/audit/recent?role=emea_desk`);
  assert.equal(auditEmea.status(), 403, 'EMEA Desk must receive 403 Forbidden on /audit/recent');

  const schemaAdmin = await (await page.request.get(`${BASE_URL}/api/schema?role=admin`)).json();
  assert.ok(schemaAdmin.tables.some((t) => t.name === 'audit_events'), 'Admin /api/schema must include audit_events');
  const schemaEmea = await (await page.request.get(`${BASE_URL}/api/schema?role=emea_desk`)).json();
  assert.ok(!schemaEmea.tables.some((t) => t.name === 'audit_events'), 'EMEA Desk /api/schema must hide audit_events');
  const emeaAcct = schemaEmea.tables.find((t) => t.name === 'accounts');
  assert.ok(emeaAcct && !emeaAcct.columns.some((c) => c.name === 'external_account_number'), 'EMEA Desk /api/schema must omit CLS-denied column');
  const schemaIex = await page.request.get(`${BASE_URL}/api/schema?role=iex_trader`);
  assert.equal(schemaIex.status(), 403, 'IEX Trader must receive 403 Forbidden on /api/schema');

  // 7d. Stateless authenticated REST SQL API (`POST /api/query`) & Admin Cedar Simulator (`POST /api/cedar/check`)
  const qEmea = await page.request.post(`${BASE_URL}/api/query?role=emea_desk&format=json`, {
    data: { sql: 'SELECT * FROM accounts LIMIT 10' },
  });
  assert.equal(qEmea.status(), 200);
  const qEmeaJson = await qEmea.json();
  assert.ok(qEmeaJson.row_count > 0 && qEmeaJson.rows.every((r) => r.currency_code === 'EUR' || r.currency_code === 'GBP'), 'EMEA /api/query must enforce Cedar RLS');
  assert.ok(qEmeaJson.columns.every((c) => c.name !== 'external_account_number'), 'EMEA /api/query must enforce Cedar CLS');

  // Dry-run DataFusion EXPLAIN via `?explain=true` proving Cedar RLS predicate pushdown
  const qExplain = await page.request.post(`${BASE_URL}/api/query?role=emea_desk&explain=true`, {
    data: { sql: 'SELECT currency_code FROM accounts' },
  });
  assert.equal(qExplain.status(), 200);
  const qExplainJson = await qExplain.json();
  assert.ok(
    qExplainJson.rows.some((r) => String(r.plan_type) === 'logical_plan' && String(r.plan).toLowerCase().includes('eur')),
    'EXPLAIN via POST /api/query?explain=true must show Cedar RLS pushdown',
  );

  const qNdjson = await page.request.post(`${BASE_URL}/api/query?role=admin&format=ndjson`, {
    data: { sql: 'SELECT venue, venue_name FROM venues ORDER BY venue' },
  });
  assert.equal(qNdjson.status(), 200);
  const ndLines = (await qNdjson.text()).trim().split('\n');
  assert.equal(ndLines.length, 4);

  // Zero-copy Apache Arrow IPC stream format on POST /api/query?format=arrow
  const qArrow = await page.request.post(`${BASE_URL}/api/query?role=admin&format=arrow`, {
    data: { sql: 'SELECT venue, venue_name FROM venues ORDER BY venue' },
  });
  assert.equal(qArrow.status(), 200);
  assert.ok(
    (qArrow.headers()['content-type'] || '').includes('application/vnd.apache.arrow.stream'),
    'expected Arrow IPC stream content-type',
  );
  assert.equal(qArrow.headers()['x-row-count'], '4', 'expected X-Row-Count=4 on Arrow IPC query');
  assert.equal(qArrow.headers()['x-authz-role'], 'admin', 'expected X-Authz-Role=admin');
  assert.ok(Number(qArrow.headers()['x-query-elapsed-ms']) >= 0, 'expected numeric X-Query-Elapsed-Ms header');
  const arrowBuf = await qArrow.body();
  assert.ok(arrowBuf.length > 32 && arrowBuf[0] === 0xff && arrowBuf[1] === 0xff && arrowBuf[2] === 0xff && arrowBuf[3] === 0xff, 'expected Arrow IPC continuation marker');

  // Content negotiation via Accept header (no ?format= param)
  const qAcceptArrow = await page.request.post(`${BASE_URL}/api/query?role=admin`, {
    headers: { Accept: 'application/vnd.apache.arrow.stream' },
    data: { sql: 'SELECT venue FROM venues ORDER BY venue' },
  });
  assert.equal(qAcceptArrow.status(), 200);
  assert.ok(
    (qAcceptArrow.headers()['content-type'] || '').includes('application/vnd.apache.arrow.stream'),
    'expected Accept-negotiated Arrow IPC stream',
  );

  // SIEM JSONL streaming format on GET /audit/recent?format=jsonl
  const auditJsonl = await page.request.get(`${BASE_URL}/audit/recent?role=admin&limit=10&format=jsonl`);
  assert.equal(auditJsonl.status(), 200);
  assert.ok((auditJsonl.headers()['content-type'] || '').includes('application/x-ndjson'));
  const auditLines = (await auditJsonl.text()).trim().split('\n').filter(Boolean);
  assert.ok(auditLines.length >= 1 && JSON.parse(auditLines[0]).decision, 'expected valid JSONL audit records');

  const qDrop = await page.request.post(`${BASE_URL}/api/query?role=admin`, {
    data: { sql: 'DROP TABLE equities' },
  });
  assert.equal(qDrop.status(), 400, 'DROP TABLE must return 400 Bad Request on /api/query');

  const qIex = await page.request.post(`${BASE_URL}/api/query?role=iex_trader`, {
    data: { sql: 'SELECT 1' },
  });
  assert.equal(qIex.status(), 403, 'IEX Trader must receive 403 Forbidden on /api/query');

  const simAdmin = await page.request.post(`${BASE_URL}/api/cedar/check?role=admin`, {
    data: { principal: 'alice', role: 'emea_desk', action: 'Query', dataset: 'account-000.csv' },
  });
  assert.equal(simAdmin.status(), 200);
  const simJson = await simAdmin.json();
  assert.equal(simJson.decision, 'allow_rls');
  assert.deepEqual(simJson.denied_columns, ['external_account_number']);
  const simEmea = await page.request.post(`${BASE_URL}/api/cedar/check?role=emea_desk`, {
    data: { role: 'admin', action: 'Query', dataset: 'account-000.csv' },
  });
  assert.equal(simEmea.status(), 403, 'EMEA Desk must receive 403 Forbidden on /api/cedar/check');

  // Admin-only Cedar Policy Syntax Validator (`POST /api/cedar/validate`)
  const valOk = await page.request.post(`${BASE_URL}/api/cedar/validate?role=admin`, {
    data: { policy: 'permit (principal in Role::"admin", action == Action::"Query", resource is Row);' },
  });
  assert.equal(valOk.status(), 200);
  const valOkJson = await valOk.json();
  assert.equal(valOkJson.valid, true);
  assert.equal(valOkJson.policy_count, 1);
  assert.ok(Array.isArray(valOkJson.preview) && valOkJson.preview.length === 12);
  assert.ok(valOkJson.preview.some((p) => p.role === 'admin' && p.dataset === 'equity-000.csv' && p.can_query === true));

  const valBad = await page.request.post(`${BASE_URL}/api/cedar/validate?role=admin`, {
    data: { policy: 'permit ( invalid cedar' },
  });
  assert.equal(valBad.status(), 400);
  const valBadJson = await valBad.json();
  assert.equal(valBadJson.valid, false);

  const valDenied = await page.request.post(`${BASE_URL}/api/cedar/validate?role=emea_desk`, {
    data: { policy: 'permit (principal, action, resource);' },
  });
  assert.equal(valDenied.status(), 403, 'EMEA Desk must receive 403 Forbidden on /api/cedar/validate');

  // Admin-only Cedar policy inspection (`GET /api/cedar/policies`) & reload (`POST /api/cedar/reload`)
  const polAdmin = await page.request.get(`${BASE_URL}/api/cedar/policies?role=admin`);
  assert.equal(polAdmin.status(), 200);
  const polJson = await polAdmin.json();
  assert.ok(polJson.policy_count >= 9 && (polJson.policy_text || '').includes('Action::"SqlQuery"'));
  const polEmea = await page.request.get(`${BASE_URL}/api/cedar/policies?role=emea_desk`);
  assert.equal(polEmea.status(), 403, 'EMEA Desk must receive 403 Forbidden on /api/cedar/policies');

  const relAdmin = await page.request.post(`${BASE_URL}/api/cedar/reload?role=admin`);
  assert.equal(relAdmin.status(), 200);
  const relJson = await relAdmin.json();
  assert.ok(relJson.policy_count >= 9);
  const relEmea = await page.request.post(`${BASE_URL}/api/cedar/reload?role=emea_desk`);
  assert.equal(relEmea.status(), 403, 'EMEA Desk must receive 403 Forbidden on /api/cedar/reload');

  // Admin-only live RBAC x RLS x CLS compliance matrix (`GET /api/cedar/matrix`)
  const matAdmin = await page.request.get(`${BASE_URL}/api/cedar/matrix?role=admin`);
  assert.equal(matAdmin.status(), 200);
  const matJson = await matAdmin.json();
  assert.ok(Array.isArray(matJson.matrix) && matJson.matrix.length >= 12);
  const matEmeaAcct = matJson.matrix.find((c) => c.role === 'emea_desk' && c.dataset === 'account-000.csv');
  assert.ok(matEmeaAcct && matEmeaAcct.denied_columns.includes('external_account_number') && matEmeaAcct.rls_predicate_count >= 1);
  const matEmeaDenied = await page.request.get(`${BASE_URL}/api/cedar/matrix?role=emea_desk`);
  assert.equal(matEmeaDenied.status(), 403, 'EMEA Desk must receive 403 Forbidden on /api/cedar/matrix');

  // Verify pure-Roc zero-JS API & Ops popover toggles open & closed cleanly
  await page.locator('#api-guide-btn').click();
  await page.waitForFunction(
    () => document.querySelector('#api-guide-popover')?.matches(':popover-open') === true,
    undefined,
    { timeout: 5000 },
  );
  await page.keyboard.press('Escape');
  await page.waitForFunction(
    () => document.querySelector('#api-guide-popover')?.matches(':popover-open') === false,
    undefined,
    { timeout: 5000 },
  );

  // Verify SQL Workbench Copy cURL button, 3-island React chart, and KPI Export Arrow link render cleanly
  assert.ok(await page.locator('#copy-sql-curl-btn').isVisible(), 'expected Copy cURL button in SQL Workbench');
  assert.ok(
    await page.locator('#live-kpi a.export-link', { hasText: 'Export Arrow' }).isVisible(),
    'expected Export Arrow link in KPI strip',
  );
  await page.locator('#toolbar button', { hasText: 'Venue VWAP Join' }).click();
  await page.waitForFunction(
    () => document.querySelectorAll('#live-chart .chart-bar-row').length >= 2,
    undefined,
    { timeout: 10000 },
  );

  // 7e. `<arrow-chart>` Columns, Scatter/Bubble SVG, and Sort toggle modes
  await page.locator('#live-chart button[data-chart-sort]').click();
  await page.waitForFunction(
    () => document.querySelector('#live-chart button[data-chart-sort]')?.getAttribute('data-chart-sort') === 'val_asc',
    undefined,
    { timeout: 3000 },
  );
  await page.locator('#live-chart button[data-chart-mode="vbar"]').click();
  await page.waitForFunction(
    () => document.querySelectorAll('#live-chart .chart-col-item').length >= 2,
    undefined,
    { timeout: 5000 },
  );
  await page.locator('#live-chart button[data-chart-mode="scatter"]').click();
  await page.waitForFunction(
    () => document.querySelectorAll('#live-chart .chart-scatter-svg .chart-scatter-point').length >= 2,
    undefined,
    { timeout: 5000 },
  );
  await page.locator('#live-chart button[data-chart-mode="hbar"]').click();
  await page.waitForFunction(
    () => document.querySelectorAll('#live-chart .chart-bar-row').length >= 2,
    undefined,
    { timeout: 5000 },
  );

  // 7f. SQL Workbench Saved Queries + localStorage persistence across full page reload
  await page.locator('#sql-save-name').fill('Smoke Bookmark');
  await page.locator('#save-sql-btn').click();
  await page.waitForFunction(
    () => (document.querySelector('#toolbar')?.textContent || '').includes('Saved (1)')
      && (document.querySelector('#toolbar')?.textContent || '').includes('Smoke Bookmark'),
    undefined,
    { timeout: 5000 },
  );
  await page.waitForFunction(
    () => (window.localStorage.getItem('roc_arrow_sql_workbench_v1') || '').includes('Smoke Bookmark'),
    undefined,
    { timeout: 5000 },
  );
  await page.goto(`${BASE_URL}/?view=sql`, { waitUntil: 'domcontentloaded' });
  await page.waitForFunction(
    () => (document.querySelector('#toolbar')?.textContent || '').includes('Saved (1)')
      && (document.querySelector('#toolbar')?.textContent || '').includes('Smoke Bookmark'),
    undefined,
    { timeout: 10000 },
  );
  await page.locator('#toolbar .saved-chip-del').first().click();
  await page.waitForFunction(
    () => !(document.querySelector('#toolbar')?.textContent || '').includes('Smoke Bookmark'),
    undefined,
    { timeout: 5000 },
  );

  // 7g. Strict AWS Cedar schema validation rejects attribute typos on /api/cedar/validate
  const badAttrCedar = await page.request.post(`${BASE_URL}/api/cedar/validate?role=admin`, {
    data: {
      policy: 'permit(principal in Role::"admin", action == Action::"Query", resource is Row) when { resource.venu == "IEX" };',
    },
  });
  assert.equal(badAttrCedar.status(), 400, 'Cedar schema validator must reject unknown resource attribute typo');
  const badAttrJson = await badAttrCedar.json();
  assert.equal(badAttrJson.valid, false);
  assert.ok(String(badAttrJson.error || '').includes('schema validation'), 'expected schema validation error message');

  // 7h. Live Admin Governance Studio (CodeMirror 6 Cedar Policy Editor + Validate Matrix) & Dataset Upload API
  await page.locator('#cedar-editor-btn').click();
  await page.waitForFunction(
    () => document.querySelector('#cedar-admin-popover')?.matches(':popover-open') === true,
    undefined,
    { timeout: 5000 },
  );
  await page.waitForFunction(
    () => (document.querySelector('#cedar-admin-popover .cm-content')?.textContent || '').includes('Action::"Query"'),
    undefined,
    { timeout: 5000 },
  );
  await page.locator('#cedar-validate-btn').click();
  await page.waitForFunction(
    () => document.querySelectorAll('#studio-panel-policy .policy-matrix-table tbody tr').length === 12,
    undefined,
    { timeout: 5000 },
  );
  // Switch to Live Compliance Matrix tab inside Admin Governance Studio
  await page.locator('#studio-tab-matrix').click();
  await page.waitForFunction(
    () => document.querySelectorAll('#studio-live-matrix-table tbody tr').length >= 12,
    undefined,
    { timeout: 5000 },
  );
  // Switch to Live Audit Trail tab and verify events + SIEM JSONL link render
  await page.locator('#studio-tab-audit').click();
  await page.waitForFunction(
    () =>
      document.querySelectorAll('#studio-audit-table tbody tr').length >= 1 &&
      Boolean(document.querySelector('#studio-audit-jsonl-link')),
    undefined,
    { timeout: 5000 },
  );
  await page.keyboard.press('Escape');
  await page.waitForFunction(
    () => document.querySelector('#cedar-admin-popover')?.matches(':popover-open') === false,
    undefined,
    { timeout: 5000 },
  );

  const upDenied = await page.request.post(`${BASE_URL}/api/datasets/upload?name=denied.csv&role=emea_desk`, {
    headers: { 'Content-Type': 'application/octet-stream' },
    data: Buffer.from('k,v\n1,a\n'),
  });
  assert.equal(upDenied.status(), 403, 'Non-admin must receive 403 on /api/datasets/upload');
  const upBad = await page.request.post(`${BASE_URL}/api/datasets/upload?name=../escape.csv&role=admin`, {
    headers: { 'Content-Type': 'application/octet-stream' },
    data: Buffer.from('k,v\n1,a\n'),
  });
  assert.equal(upBad.status(), 400, 'Path traversal upload name must return 400');

  // Dynamic Cedar-scoped catalog discovery (`GET /api/datasets`)
  const dsEmea = await page.request.get(`${BASE_URL}/api/datasets?role=emea_desk`);
  assert.equal(dsEmea.status(), 200);
  const dsJson = await dsEmea.json();
  const dsAcct = dsJson.datasets.find((d) => d.alias === 'accounts');
  assert.ok(dsAcct && dsAcct.denied_columns.includes('external_account_number'), 'EMEA /api/datasets must report CLS hidden column');
  assert.equal(dsAcct.can_live_tape, false, 'EMEA /api/datasets must report LiveTape denied');

  // 8. Pure-Roc Row Detail Inspector + Theme toggle (System -> Dark via CSS color-scheme + :has())
  await page.waitForFunction(
    () => /Nasdaq|New York|Cboe|Investors/i.test(document.querySelector('#live-grid .ag-row')?.textContent || ''),
    undefined,
    { timeout: 10000 },
  );
  await page.locator('#live-grid .ag-row').first().click();
  await page.waitForFunction(() => {
    const panel = document.querySelector('#inspector-panel');
    return Boolean(panel?.querySelector('.row-detail-grid'));
  }, undefined, { timeout: 5000 });
  await page.locator('#inspector-panel button', { hasText: 'Clear' }).click();
  await page.waitForFunction(() => {
    const panel = document.querySelector('#inspector-panel');
    return !panel?.querySelector('.row-detail-grid');
  }, undefined, { timeout: 5000 });

  await page.locator('#theme-toggle-btn').click();
  await page.waitForFunction(() => {
    const hdr = document.querySelector('#app-header');
    return hdr?.getAttribute('data-theme') === 'dark' && window.location.search.includes('theme=dark');
  }, undefined, { timeout: 5000 });

  // 8b. HTTP Security Headers, Cache-Control, Gzip Compression, OpenAPI 3.1 + ETag/304, Health/Readiness & Metrics
  const openapiRes = await page.request.get(`${BASE_URL}/openapi.json`, {
    headers: { 'Accept-Encoding': 'gzip' },
  });
  assert.equal(openapiRes.status(), 200);
  assert.equal(openapiRes.headers()['content-encoding'], 'gzip', 'expected gzip compression on /openapi.json');
  const openapiEtag = openapiRes.headers()['etag'];
  assert.ok(openapiEtag && openapiEtag.includes('openapi-2.11.0'), 'expected ETag on /openapi.json');
  const openapi304 = await page.request.get(`${BASE_URL}/openapi.json`, {
    headers: { 'If-None-Match': openapiEtag },
  });
  assert.equal(openapi304.status(), 304, 'expected 304 Not Modified on matching ETag');
  const openapi = await openapiRes.json();
  assert.equal(openapi.openapi, '3.1.0');
  assert.ok(
    openapi.paths['/api/schema'] && openapi.paths['/readyz'] && openapi.paths['/api/cedar/policies'] && openapi.paths['/api/cedar/reload'],
    'expected core paths in /openapi.json',
  );
  const vendorRes = await page.request.get(`${BASE_URL}/vendor/datastar.js`);
  assert.equal(vendorRes.status(), 200);
  assert.ok((vendorRes.headers()['cache-control'] || '').includes('immutable'), 'expected immutable Cache-Control on /vendor/*');
  assert.equal(dsEmea.headers()['cache-control'], 'no-store', 'expected no-store Cache-Control on /api/*');
  const homeRes = await page.request.get(`${BASE_URL}/`);
  assert.equal(homeRes.status(), 200);
  const h = homeRes.headers();
  assert.equal(h['x-content-type-options'], 'nosniff');
  assert.equal(h['x-frame-options'], 'DENY');
  assert.ok((h['content-security-policy'] || '').includes("default-src 'self'"), 'expected strict air-gapped CSP');
  assert.ok((h['x-request-id'] || '').length > 0, 'expected X-Request-Id header');

  const health = await page.request.get(`${BASE_URL}/healthz`);
  assert.equal(health.status(), 200);
  const ver = await page.request.get(`${BASE_URL}/api/version`);
  assert.equal(ver.status(), 200);
  const verJson = await ver.json();
  assert.equal(verJson.name, 'roc-axum-arrow');
  assert.equal(verJson.version, '2.11.0');
  const ready = await page.request.get(`${BASE_URL}/readyz`);
  assert.equal(ready.status(), 200);
  const readyJson = await ready.json();
  assert.equal(readyJson.status, 'ready');
  const metricsRes = await page.request.get(`${BASE_URL}/metrics`);
  assert.equal(metricsRes.status(), 200);
  const metrics = await metricsRes.json();
  assert.equal(metrics.authz_engine, 'cedar-4.15');
  assert.ok(metrics.cedar_policies >= 9);

  const promRes = await page.request.get(`${BASE_URL}/metrics/prometheus`);
  assert.equal(promRes.status(), 200);
  const promText = await promRes.text();
  assert.ok(promText.includes('# TYPE roc_arrow_cedar_policies gauge'), 'expected Prometheus gauge header');
  assert.ok(promText.includes('roc_arrow_audit_decisions_total{decision="allow_rls"}'), 'expected Prometheus audit decision counter');
  assert.ok(promText.includes('roc_arrow_rate_limited_total'), 'expected Prometheus rate-limit counter');
  assert.ok(promText.includes('# TYPE roc_arrow_query_duration_ms histogram'), 'expected Prometheus query latency histogram');
  assert.ok(/roc_arrow_query_duration_ms_count [1-9]/.test(promText), 'expected recorded query latency histogram samples');
  assert.ok(promText.includes('# TYPE roc_arrow_active_ws_connections gauge'), 'expected active WS gauge');
  assert.ok(/roc_arrow_http_requests_total\{status_class="2xx"\} [1-9]/.test(promText), 'expected HTTP 2xx RED counter');

  // 8c. Air-gapped interactive OpenAPI 3.1 explorer (`GET /docs`)
  await page.goto(`${BASE_URL}/docs`, { waitUntil: 'domcontentloaded' });
  await page.waitForFunction(
    () => document.querySelectorAll('#endpoints .ep').length >= 15,
    undefined,
    { timeout: 10000 },
  );
  await page.locator('#btn-run-sql').click();
  await page.waitForFunction(
    () => (document.querySelector('#try-out')?.textContent || '').includes('HTTP 200') && (document.querySelector('#try-out')?.textContent || '').includes('Cboe BZX Equities'),
    undefined,
    { timeout: 10000 },
  );

  // 9. Verify zero console errors & zero external CDN requests
  assert.deepEqual(externalRequests, [], `Unexpected external requests: ${externalRequests.join(', ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors: ${consoleErrors.join('; ')}`);

  await browser.close();
  console.log('Playwright E2E smoke test PASSED (zero console errors, zero CDN requests, Cedar RLS + 403 + UI parity verified).');
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
