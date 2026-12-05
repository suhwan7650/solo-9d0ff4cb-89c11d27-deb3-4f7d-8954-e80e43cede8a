"""Demo + self-check for the local TXT forwarder.

Runs against the Docker Compose stack (or a local process stack with the same
ports) and proves, over real DNS sockets and the forwarder's HTTP API:

  1. A short-TTL sample (TTL=3 pushed to *both* authoritative nodes) is served
     by the forwarder with a TTL that counts down 3 -> 2 -> 1 from its cache,
     and ``GET /api/lookup`` (the same endpoint exposed at /docs) returns the
     genuine wire response.
  2. Refresh interleaving: an earlier same-name refresh slowed with the
     nodes' ``/admin/dns-delay`` hook returns OLD after a later refresh already
     adopted NEW; the late OLD is discarded and DNS keeps returning NEW.
  3. With ``--docker-outage`` it additionally stops ns1/ns2 via Compose,
     watches the TTL-0 grace answers turn into SERVFAIL, starts the nodes
     again (their in-memory zones come back empty) and verifies the empty
     answer clears the old cached value.

Usage:
    python scripts/forwarder_demo.py
    python scripts/forwarder_demo.py --docker-outage
    # against a non-compose local stack:
    python scripts/forwarder_demo.py --fwd-dns 127.0.0.1:5353 \
        --fwd-api http://127.0.0.1:8080 \
        --ns1-api http://127.0.0.1:8053 --ns2-api http://127.0.0.1:8054
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
from dnslib import QTYPE, DNSRecord


SHORT_NAME = "_acme-challenge.short.example.com"
SHORT_VALUE = "short-ttl-v1"
SHORT_TTL = 3
INTERLEAVE_NAME = "_acme-challenge.interleave.example.com"
OLD_VALUE = "interleave-OLD"
NEW_VALUE = "interleave-NEW"


def show(label: str, body) -> None:
    print(f"\n=== {label} ===")
    print(json.dumps(body, indent=2, ensure_ascii=False, default=str))


class Checker:
    def __init__(self) -> None:
        self.failed = False

    def check(self, cond: bool, msg: str) -> None:
        print(("  OK   " if cond else "  FAIL ") + msg)
        self.failed = self.failed or not cond


def dns_txt(port: int, name: str, timeout: float = 3.0) -> dict:
    """Query the forwarder's real DNS port; return rcode/ttls/values."""
    q = DNSRecord.question(name if name.endswith(".") else name + ".", "TXT")
    raw = q.send("127.0.0.1", port, timeout=timeout)
    reply = DNSRecord.parse(raw)
    if reply.header.tc:
        raw = q.send("127.0.0.1", port, tcp=True, timeout=timeout)
        reply = DNSRecord.parse(raw)
    values, ttls = [], []
    for rr in reply.rr:
        if rr.rtype == QTYPE.TXT:
            values.append(b"".join(bytes(c) for c in rr.rdata.data).decode("utf-8", "replace"))
            ttls.append(int(rr.ttl))
    return {"rcode": int(reply.header.rcode), "values": sorted(values), "ttls": ttls}


def push_zone(api: str, name: str, values: list[str], ttl: int, generation: int) -> dict:
    r = httpx.post(
        f"{api}/zone",
        json={"name": name, "values": values, "ttl": ttl, "generation": generation},
        timeout=5,
    )
    r.raise_for_status()
    return r.json()


def wait_node_health(api: str, timeout: float = 40.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{api}/health", timeout=2).status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fwd-dns", default="127.0.0.1:5353", help="forwarder DNS host:port")
    ap.add_argument("--fwd-api", default="http://127.0.0.1:8080")
    ap.add_argument("--ns1-api", default="http://127.0.0.1:8053")
    ap.add_argument("--ns2-api", default="http://127.0.0.1:8054")
    ap.add_argument("--docker-outage", action="store_true",
                    help="stop/start ns1+ns2 via docker compose for the outage phase")
    ap.add_argument("--compose-dir", default=str(Path(__file__).resolve().parent.parent))
    args = ap.parse_args()

    fwd_host, _, fwd_port_s = args.fwd_dns.partition(":")
    fwd_port = int(fwd_port_s or "5353")
    fwd = httpx.Client(base_url=args.fwd_api, timeout=15)
    chk = Checker()
    gen_base = int(time.time())

    # 0. clean forwarder cache (authoritative zones are left untouched)
    fwd.post("/admin/reset")
    print("forwarder health:", json.dumps(fwd.get("/health").json(), ensure_ascii=False))

    # 1. short-TTL sample on BOTH authoritative nodes -----------------------
    print("\n########## 1. 短 TTL 样例 (ttl=%s) ##########" % SHORT_TTL)
    for api, node in ((args.ns1_api, "ns1"), (args.ns2_api, "ns2")):
        out = push_zone(api, SHORT_NAME, [SHORT_VALUE], SHORT_TTL, gen_base)
        print(f"push {SHORT_NAME} ttl={SHORT_TTL} gen={gen_base} -> {node}: {out.get('status')}")
    chk.check(wait_node_health(args.ns1_api) and wait_node_health(args.ns2_api),
              "both authoritative nodes healthy")

    seq_ttls = []
    for i, wait_s in enumerate((0.0, 1.1, 1.1)):
        if wait_s:
            time.sleep(wait_s)
        ans = dns_txt(fwd_port, SHORT_NAME)
        seq_ttls.append(ans["ttls"][0] if ans["ttls"] else None)
        show(f"forwarder DNS query #{i+1} {SHORT_NAME}", ans)
        chk.check(ans["rcode"] == 0 and ans["values"] == [SHORT_VALUE],
                  f"query #{i+1} returns {SHORT_VALUE} (rcode=NOERROR)")
    chk.check(seq_ttls[0] == SHORT_TTL, f"first wire TTL is {SHORT_TTL} (got {seq_ttls[0]})")
    chk.check(seq_ttls[1] is not None and seq_ttls[1] < seq_ttls[0],
              f"TTL decrements: {seq_ttls[0]} -> {seq_ttls[1]}")
    chk.check(seq_ttls[2] is not None and seq_ttls[2] < seq_ttls[1],
              f"TTL keeps decrementing: {seq_ttls[1]} -> {seq_ttls[2]}")

    # The /docs-backed endpoint performs a real DNS round trip to the forwarder.
    look = fwd.get("/api/lookup", params={"name": SHORT_NAME}).json()
    show("GET /api/lookup (the endpoint documented at /docs)", look)
    chk.check(look["dns"]["rcode_name"] == "NOERROR", "/api/lookup reports NOERROR wire response")
    chk.check(look["dns"]["answers"] and look["dns"]["answers"][0]["txt"] == [SHORT_VALUE],
              "/api/lookup shows the real TXT answer")
    chk.check(look["cache"]["values"] == [SHORT_VALUE], "cache view agrees with the wire answer")
    print("\nOpen http://127.0.0.1:8080/docs -> GET /api/lookup -> Try it out ->", SHORT_NAME)

    # 2. refresh interleaving ------------------------------------------------
    print("\n########## 2. 同名刷新交错：先发起的晚回来不能覆盖新答复 ##########")
    push_zone(args.ns1_api, INTERLEAVE_NAME, [OLD_VALUE], 60, gen_base + 10)
    push_zone(args.ns2_api, INTERLEAVE_NAME, [OLD_VALUE], 60, gen_base + 10)
    warm = dns_txt(fwd_port, INTERLEAVE_NAME)
    show("warm cache with OLD", warm)
    chk.check(warm["values"] == [OLD_VALUE], "cache warmed with OLD value")

    # Slow every authoritative DNS reply by 1.2s for the R1 round.
    for api in (args.ns1_api, args.ns2_api):
        httpx.post(f"{api}/admin/dns-delay", params={"ms": 1200}, timeout=5).raise_for_status()

    r1_box: dict = {}

    def trigger_r1() -> None:
        try:
            r = fwd.post("/admin/refresh", json={"name": INTERLEAVE_NAME})
            r1_box["resp"] = r.json()
        except Exception as exc:  # pragma: no cover - diagnostic
            r1_box["error"] = repr(exc)

    t_r1 = threading.Thread(target=trigger_r1, daemon=True)
    t_r1.start()
    time.sleep(0.6)  # let R1's upstream queries enter the nodes' delayed handlers

    # While R1 is in flight, the zone moves to NEW and the delay is removed;
    # R1's already-built replies still carry OLD (delay is post-build).
    push_zone(args.ns1_api, INTERLEAVE_NAME, [NEW_VALUE], 60, gen_base + 11)
    push_zone(args.ns2_api, INTERLEAVE_NAME, [NEW_VALUE], 60, gen_base + 11)
    for api in (args.ns1_api, args.ns2_api):
        httpx.post(f"{api}/admin/dns-delay", params={"ms": 0}, timeout=5).raise_for_status()

    r2 = fwd.post("/admin/refresh", json={"name": INTERLEAVE_NAME}).json()
    show("R2 (started later, returns NEW first)", r2)
    chk.check(r2["refresh"]["ok"] and r2["refresh"]["adopted"], "R2 NEW answer adopted")
    chk.check(r2["refresh"]["adopted_answer"]["values"] == [NEW_VALUE], "R2 adopted NEW")

    t_r1.join(timeout=10)
    show("R1 (started earlier, OLD returns late)", r1_box)
    chk.check("resp" in r1_box, "R1 refresh completed")
    if "resp" in r1_box:
        r1 = r1_box["resp"]["refresh"]
        chk.check(r1["ok"], "R1 upstream round succeeded")
        chk.check(r1["adopted"] is False, "late R1 OLD was rejected by the ordering guard")

    final = dns_txt(fwd_port, INTERLEAVE_NAME)
    show("forwarder DNS answer after interleaving", final)
    chk.check(final["values"] == [NEW_VALUE], "forwarder still serves NEW, OLD never resurrected")
    cache_view = fwd.get("/api/cache").json()
    entry = next(e for e in cache_view["entries"] if e["name"] == INTERLEAVE_NAME)
    kinds = [e["kind"] for e in entry["events"]]
    show("interleave cache events", {"seq": entry["seq"], "values": entry["values"], "event_kinds": kinds})
    chk.check("discard_stale" in kinds, "cache event log records the discarded late refresh")

    # 3. optional real container outage / recovery-empty ---------------------
    if args.docker_outage:
        print("\n########## 3. 双节点断连 -> 宽限 TTL0 -> SERVFAIL -> 恢复答空 ##########")
        # Use a short grace so the observation window stays short.
        fwd.post("/admin/config", json={"grace_period": 6, "upstream_timeout": 1.0}).raise_for_status()
        # Re-push the short sample and refresh it so the TTL clock starts now.
        push_zone(args.ns1_api, SHORT_NAME, [SHORT_VALUE], SHORT_TTL, gen_base + 20)
        push_zone(args.ns2_api, SHORT_NAME, [SHORT_VALUE], SHORT_TTL, gen_base + 20)
        fwd.post("/admin/refresh", json={"name": SHORT_NAME})
        dns_txt(fwd_port, SHORT_NAME)

        print("running: docker compose stop ns1 ns2")
        subprocess.run(["docker", "compose", "stop", "ns1", "ns2"], cwd=args.compose_dir, check=True)
        timeline = []
        saw_grace_zero = False
        saw_servfail = False
        deadline = time.time() + 16
        while time.time() < deadline:
            ans = dns_txt(fwd_port, SHORT_NAME, timeout=4)
            timeline.append({"t": round(time.time() - deadline + 16, 1), **ans})
            if ans["rcode"] == 0 and ans["values"] == [SHORT_VALUE] and ans["ttls"] == [0]:
                saw_grace_zero = True
            if ans["rcode"] == 2:
                saw_servfail = True
                break
            time.sleep(0.5)
        show("outage probe timeline (relative seconds)", timeline)
        chk.check(saw_grace_zero, "during grace window: old value returned with TTL 0")
        chk.check(saw_servfail, "after TTL+grace: SERVFAIL")

        print("running: docker compose start ns1 ns2")
        subprocess.run(["docker", "compose", "start", "ns1", "ns2"], cwd=args.compose_dir, check=True)
        chk.check(wait_node_health(args.ns1_api) and wait_node_health(args.ns2_api),
                  "both authoritative nodes healthy again")
        # Containers restarted their processes: in-memory zones are empty.
        recovered_empty = None
        for _ in range(20):
            recovered_empty = dns_txt(fwd_port, SHORT_NAME, timeout=4)
            if recovered_empty["rcode"] == 0 and recovered_empty["values"] == []:
                break
            time.sleep(0.5)
        show("forwarder answer after nodes recover with empty zone", recovered_empty)
        chk.check(recovered_empty["rcode"] == 0 and recovered_empty["values"] == [],
                  "recovery empty NOERROR cleared the old cached value")

        # Leave the stack in the short-TTL sample state.
        push_zone(args.ns1_api, SHORT_NAME, [SHORT_VALUE], SHORT_TTL, gen_base + 30)
        push_zone(args.ns2_api, SHORT_NAME, [SHORT_VALUE], SHORT_TTL, gen_base + 30)
        fwd.post("/admin/refresh", json={"name": SHORT_NAME})
        chk.check(dns_txt(fwd_port, SHORT_NAME)["values"] == [SHORT_VALUE],
                  "sample value re-published and served after recovery")

    print("\nRESULT:", "FAIL" if chk.failed else "ALL CHECKS PASSED")
    return 1 if chk.failed else 0


if __name__ == "__main__":
    sys.exit(main())
