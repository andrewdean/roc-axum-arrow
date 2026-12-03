#!/usr/bin/env node
// Zero-dependency Node 22+ client example for roc-axum-arrow REST SQL & Cedar APIs.
// Usage: BASE_URL=http://127.0.0.1:3000 node examples/query_client.mjs

const BASE_URL = process.env.BASE_URL || 'http://127.0.0.1:3000';
const AUTH_HEADERS = process.env.AUTH_BEARER
  ? { Authorization: `Bearer ${process.env.AUTH_BEARER}` }
  : {};

async function main() {
  // 1. Runtime build & engine version
  const ver = await fetch(`${BASE_URL}/api/version`, { headers: AUTH_HEADERS }).then((r) => r.json());
  console.log(`Connected to ${ver.name} v${ver.version} (flight=${ver.flight_enabled}, authz=${ver.authz_engine})`);

  // 2. Cedar-filtered dataset catalog discovery
  const ds = await fetch(`${BASE_URL}/api/datasets?role=emea_desk`, { headers: AUTH_HEADERS }).then((r) => r.json());
  console.log(`EMEA Desk visible datasets: ${ds.datasets.map((d) => `${d.alias}(${d.format})`).join(', ')}`);

  // 3. Stateless Cedar-scoped SQL query (JSON)
  const jsonRes = await fetch(`${BASE_URL}/api/query?format=json&role=emea_desk`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...AUTH_HEADERS },
    body: JSON.stringify({ sql: 'SELECT currency_code, account_type, COUNT(*) AS n FROM accounts GROUP BY 1, 2 ORDER BY n DESC' }),
  });
  const jsonBody = await jsonRes.json();
  console.log(
    `POST /api/query (JSON): HTTP ${jsonRes.status}, rows=${jsonRes.headers.get('x-row-count')}, elapsed=${jsonRes.headers.get('x-query-elapsed-ms')}ms`,
  );
  console.log(JSON.stringify(jsonBody.rows, null, 2));

  // 4. Zero-copy Apache Arrow IPC binary stream (`application/vnd.apache.arrow.stream`)
  const arrowRes = await fetch(`${BASE_URL}/api/query?format=arrow&role=admin`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...AUTH_HEADERS },
    body: JSON.stringify({ sql: 'SELECT venue, venue_name, region FROM venues ORDER BY venue' }),
  });
  const arrowBytes = new Uint8Array(await arrowRes.arrayBuffer());
  console.log(
    `POST /api/query (Arrow IPC): HTTP ${arrowRes.status}, content-type=${arrowRes.headers.get('content-type')}, bytes=${arrowBytes.byteLength}, rows=${arrowRes.headers.get('x-row-count')}`,
  );
  if (arrowRes.status !== 200 || arrowBytes.byteLength < 32) {
    throw new Error('Arrow IPC query failed');
  }

  // 5. Admin Cedar policy syntax linter dry-run (`POST /api/cedar/validate`)
  const valRes = await fetch(`${BASE_URL}/api/cedar/validate?role=admin`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...AUTH_HEADERS },
    body: JSON.stringify({
      policy: 'permit (principal in Role::"admin", action == Action::"Query", resource is Row);',
    }),
  });
  const valJson = await valRes.json();
  console.log(`POST /api/cedar/validate: valid=${valJson.valid}, policies=${valJson.policy_count}, preview_cells=${valJson.preview.length}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
