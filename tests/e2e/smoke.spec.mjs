// Automated Playwright E2E smoke test for roc-axum-arrow.
// Run with: BASE_URL=http://127.0.0.1:3000 node tests/e2e/smoke.spec.mjs
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const BASE_URL = process.env.BASE_URL || 'http://127.0.0.1:3000';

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

  // 4. RBAC Row-Level Security: EMEA Desk on Accounts restricts to EUR + GBP (7 rows)
  //    and CANNOT be cleared by Clear Filters!
  await page.getByRole('tab', { name: /Accounts/ }).click();
  await page.waitForFunction(() => (document.querySelector('#live-chart')?.textContent || '').includes('14 rows'), { timeout: 10000 });
  await page.getByRole('button', { name: 'EMEA Desk' }).click();
  await page.waitForFunction(() => {
    const header = document.querySelector('#app-header')?.textContent || '';
    const chart = document.querySelector('#live-chart')?.textContent || '';
    return header.includes('RLS: currency IN (EUR, GBP)') && chart.includes('7 rows');
  }, { timeout: 10000 });
  await page.getByRole('button', { name: 'Clear Filters' }).click();
  await page.waitForTimeout(400);
  const chartAfterClear = await page.locator('#live-chart').textContent();
  assert.ok(chartAfterClear?.includes('7 rows'), `RLS must remain enforced after Clear Filters, got: ${chartAfterClear}`);

  // 5. Health & Metrics endpoints
  const health = await page.request.get(`${BASE_URL}/healthz`);
  assert.equal(health.status(), 200);
  const metrics = await page.request.get(`${BASE_URL}/metrics`);
  assert.equal(metrics.status(), 200);

  // 6. Verify zero console errors & zero external CDN requests
  assert.deepEqual(externalRequests, [], `Unexpected external requests: ${externalRequests.join(', ')}`);
  assert.deepEqual(consoleErrors, [], `Unexpected console errors: ${consoleErrors.join('; ')}`);

  await browser.close();
  console.log('Playwright E2E smoke test PASSED (zero console errors, zero CDN requests, RLS verified).');
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
