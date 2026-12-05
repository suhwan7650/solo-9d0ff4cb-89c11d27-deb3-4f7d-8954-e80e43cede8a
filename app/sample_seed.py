"""One-shot Compose helper: publish the short-TTL sample record to both nodes.

After ``docker compose up`` the sample name
``_acme-challenge.short.example.com`` serves ``short-ttl-v1`` with TTL 3 on
*both* authoritative nodes, so the forwarder's ``/docs`` page can be queried
for it immediately and the TTL countdown (3 -> 2 -> 1) is observable.

The push is idempotent: a fixed generation is used and identical content is
reported as ``noop`` by the nodes.  Exits non-zero if either node cannot be
reached or rejects the record, so a Compose ``depends_on:
service_completed_successfully`` gate can hold the forwarder until the sample
is in place.
"""

from __future__ import annotations

import os
import sys
import time

import httpx

SAMPLE_NAME = "_acme-challenge.short.example.com"
SAMPLE_VALUE = "short-ttl-v1"
SAMPLE_TTL = 3
# Fixed, monotonic-by-construction generation for the sample name.  The node
# rejects only strictly older generations for the same name; recreating the
# containers gives fresh in-memory zones, and re-pushing the same gen/content
# on a live node is a noop.
SAMPLE_GENERATION = 2026120501


def wait_healthy(api: str, timeout: float = 40.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{api}/health", timeout=2).status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def seed_node(api: str) -> bool:
    if not wait_healthy(api):
        print(f"sample-seed: {api} never became healthy", file=sys.stderr)
        return False
    try:
        r = httpx.post(
            f"{api}/zone",
            json={
                "name": SAMPLE_NAME,
                "values": [SAMPLE_VALUE],
                "ttl": SAMPLE_TTL,
                "generation": SAMPLE_GENERATION,
            },
            timeout=5,
        )
        r.raise_for_status()
        body = r.json()
        print(
            f"sample-seed: {api} {SAMPLE_NAME}={SAMPLE_VALUE!r} ttl={SAMPLE_TTL} "
            f"-> {body.get('status')}"
        )
        return body.get("status") in ("applied", "noop")
    except Exception as exc:
        print(f"sample-seed: push to {api} failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return False


def main() -> int:
    apis = [
        os.environ.get("NODE1_API", "http://ns1:8053").rstrip("/"),
        os.environ.get("NODE2_API", "http://ns2:8054").rstrip("/"),
    ]
    ok = all(seed_node(api) for api in apis)
    if ok:
        print(
            f"sample-seed: done. Query the forwarder at "
            f"http://127.0.0.1:8080/docs (name={SAMPLE_NAME}) or "
            f"`dig @127.0.0.1 -p 5353 TXT {SAMPLE_NAME}`"
        )
        return 0
    print("sample-seed: FAILED to seed both authoritative nodes", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
