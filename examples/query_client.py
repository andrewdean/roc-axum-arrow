#!/usr/bin/env python3
"""Zero-copy Apache Arrow IPC REST SQL client example for roc-axum-arrow.

Requires only Python stdlib (plus optional `pyarrow` for decoding Arrow IPC streams):
    BASE_URL=http://127.0.0.1:3000 python3 examples/query_client.py
"""
import json
import os
import urllib.request

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:3000")
HEADERS = {"Content-Type": "application/json"}
if os.environ.get("AUTH_BEARER"):
    HEADERS["Authorization"] = f"Bearer {os.environ['AUTH_BEARER']}"

sql = "SELECT venue, venue_name, region, fee_bps FROM venues ORDER BY venue"
req = urllib.request.Request(
    f"{BASE_URL}/api/query?format=arrow&role=admin",
    data=json.dumps({"sql": sql}).encode("utf-8"),
    headers=HEADERS,
    method="POST",
)
with urllib.request.urlopen(req) as resp:
    raw = resp.read()
    print(
        f"HTTP {resp.status} | rows={resp.headers.get('X-Row-Count')} | "
        f"elapsed={resp.headers.get('X-Query-Elapsed-Ms')}ms | bytes={len(raw)}"
    )

try:
    import pyarrow as pa
    with pa.ipc.open_stream(raw) as reader:
        table = reader.read_all()
        print(table.to_pylist())
except ImportError:
    print("Install pyarrow (`pip install pyarrow`) to decode the zero-copy Arrow IPC stream directly.")
