"""Local demo: drive the compose stack through the required scenarios.

Run against the compose stack (or any planner URL):

    python scripts/demo.py --base http://127.0.0.1:8000

The script prints each step as JSON so the output doubles as evidence.
"""

from __future__ import annotations

import argparse
import json
import sys

import httpx


def show(label: str, body) -> None:
    print(f"\n=== {label} ===")
    print(json.dumps(body, indent=2, ensure_ascii=False))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8000")
    ap.add_argument("--ns1", default="http://127.0.0.1:8053")
    ap.add_argument("--ns2", default="http://127.0.0.1:8054")
    args = ap.parse_args()
    ns1 = args.ns1.rstrip("/")
    ns2 = args.ns2.rstrip("/")
    base = args.base.rstrip("/")
    c = httpx.Client(base_url=base, timeout=10)
    failed = False

    def check(cond: bool, msg: str) -> None:
        nonlocal failed
        print(("  OK   " if cond else "  FAIL ") + msg)
        failed = failed or not cond

    # 0. clean slate so the script is repeatable
    c.post("/admin/reset")
    c.post(f"{ns1}/admin/reset")
    c.post(f"{ns2}/admin/reset")
    show("initial state", c.get("/state").json())

    # 1. two orders sharing one validation name
    for oid, value in (("order-A", "txt-A"), ("order-B", "txt-B")):
        show(
            f"create {oid}",
            c.post(
                "/orders",
                json={
                    "order_id": oid,
                    "name": "_acme-challenge.demo.example.com",
                    "txt_value": value,
                },
            ).json(),
        )
    r = c.get("/orders/order-A/readiness").json()
    show("readiness order-A (both nodes)", r)
    check(r["ready"] and not r["missing_nodes"], "order-A ready on both nodes")

    # 2. ns2 lags -> readiness reports ns2 only
    c.post(f"{ns2}/admin/delay", params={"ms": 500})
    c.post(
        "/orders",
        json={
            "order_id": "order-C",
            "name": "_acme-challenge.demo.example.com",
            "txt_value": "txt-C",
        },
    )
    r = c.get("/orders/order-C/readiness").json()
    show("readiness order-C while ns2 lags", r)
    check(r["missing_nodes"] == ["ns2"], "only ns2 reported missing")
    check(r["nodes"]["ns1"]["seen"], "ns1 already serves the new value")

    # 3. close one order, other's value must remain
    r = c.post("/orders/order-A/close").json()
    show("close order-A", r)
    r = c.get("/orders/order-B/readiness").json()
    show("readiness order-B after closing order-A", r)
    check(r["ready"], "order-B still verifiable")

    # 4. failure injection on ns2 and retry
    c.post(f"{ns2}/admin/fail", params={"after": 0})
    c.post(
        "/orders",
        json={
            "order_id": "order-D",
            "name": "_acme-challenge.demo.example.com",
            "txt_value": "txt-D",
        },
    )
    r = c.get("/orders/order-D/readiness").json()
    show("readiness order-D while ns2 fails pushes", r)
    check(r["missing_nodes"] == ["ns2"], "ns1 still serving despite ns2 failure")

    c.post(f"{ns2}/admin/fail", params={"after": -1})
    c.post(f"{ns2}/admin/delay", params={"ms": 0})
    show("retry", c.post("/retry").json()["retried"])
    r = c.get("/orders/order-D/readiness").json()
    show("readiness order-D after retry", r)
    check(r["ready"], "order-D ready after retry")

    # 5. late old update must not overwrite newer.  Use a name the planner is
    # not managing so the raw node-level guard can be shown in isolation; the
    # same guard is what protects planner pushes that arrive out of order.
    import httpx as _hx

    late_name = "_acme-challenge.late.example.com"
    _hx.post(
        f"{ns2}/zone",
        json={"name": late_name, "values": ["old-txt"], "ttl": 300, "generation": 5},
        timeout=3,
    )
    new = _hx.post(
        f"{ns2}/zone",
        json={"name": late_name, "values": ["new-txt"], "ttl": 300, "generation": 6},
        timeout=3,
    ).json()
    late = _hx.post(
        f"{ns2}/zone",
        json={"name": late_name, "values": ["old-txt"], "ttl": 300, "generation": 5},
        timeout=3,
    ).json()
    show("ns2 zone after late old push", _hx.get(f"{ns2}/zone", timeout=3).json())
    check(late["status"] == "stale", "late old generation rejected")
    check(new["status"] == "applied", "newer generation applied")

    # 6. coalesced mode
    show("switch to coalesced mode", c.post("/mode", json={"mode": "coalesced", "coalesce_ms": 400}).json())
    c.post(
        "/orders",
        json={
            "order_id": "order-E",
            "name": "_acme-challenge.demo.example.com",
            "txt_value": "txt-E",
        },
    )
    import time

    time.sleep(0.8)
    state = c.get("/state").json()
    show("state after coalesced window", {
        "pending_coalesce": state["pending_coalesce"],
        "desired": state["desired"].get("_acme-challenge.demo.example.com"),
        "recent_publish_events": state["publish_events"][-3:],
    })
    r = c.get("/orders/order-E/readiness").json()
    show("readiness order-E after coalesced window", r)
    check(r["ready"], "coalesced publish reached both nodes")
    c.post("/mode", json={"mode": "immediate", "coalesce_ms": 400})

    # final
    show("final state", c.get("/state").json())
    print("\nRESULT:", "FAIL" if failed else "ALL CHECKS PASSED")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
