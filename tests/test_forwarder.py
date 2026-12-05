"""End-to-end tests for the local TXT caching forwarder.

The tests run the *real* ``app.forwarder`` DNS + HTTP planes against two
scriptable but real dnslib authoritative servers (real UDP sockets), so the
scenarios are exercised exactly as in Docker:

* TTL countdown while the cache is fresh and no re-query happens;
* first NOERROR from either node is adopted; an empty NOERROR clears the
  old value and is itself cached;
* both upstreams unreachable -> TTL 0 stale value inside the grace window,
  SERVFAIL after it; recovery with an empty answer clears the old cache;
* overlapping same-name refreshes ordered by start token: the earlier
  refresh returning late cannot overwrite a newer value -- or a newer empty
  answer;
* a slow/gated upstream for one name does not block queries for other names;
* the /docs-backed ``/api/lookup`` endpoint returns the genuine wire reply.
"""

from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

import pytest
from dnslib import QTYPE, RR, TXT, DNSRecord
from dnslib.server import BaseResolver, DNSLogger, DNSServer
from fastapi.testclient import TestClient

from app.dns_node import txt_chunks
from app.forwarder import (
    Forwarder,
    ForwardResolver,
    Upstream,
    build_app,
)


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def dns_query(port: int, name: str, qtype: str = "TXT", timeout: float = 3.0,
              tcp: bool = False) -> DNSRecord:
    q = DNSRecord.question(name if name.endswith(".") else name + ".", qtype)
    raw = q.send("127.0.0.1", port, tcp=tcp, timeout=timeout)
    return DNSRecord.parse(raw)


def txt_values(reply: DNSRecord) -> List[str]:
    return sorted(
        b"".join(bytes(c) for c in rr.rdata.data).decode("utf-8", "replace")
        for rr in reply.rr
        if rr.rtype == QTYPE.TXT
    )


def txt_ttls(reply: DNSRecord) -> List[int]:
    return [int(rr.ttl) for rr in reply.rr if rr.rtype == QTYPE.TXT]


@dataclass
class ScriptedReply:
    rcode: int = 0
    values: List[str] = field(default_factory=list)
    ttl: int = 10
    delay: float = 0.0
    gate: Optional[threading.Event] = None
    entered: Optional[threading.Event] = None


ScriptFn = Callable[[str, str, int], ScriptedReply]


class ScriptedResolver(BaseResolver):
    def __init__(self, node: "ScriptedAuthoritative") -> None:
        self.node = node

    def resolve(self, request, handler):
        node = self.node
        name = str(request.q.qname).rstrip(".").lower()
        qtype = str(request.q.qtype)
        with node.lock:
            node.name_counts[name] = node.name_counts.get(name, 0) + 1
            idx = node.name_counts[name]
            node.calls.append({"name": name, "qtype": qtype, "idx": idx, "t": time.monotonic()})
            script = node.script
        action = script(name, qtype, idx)

        if action.entered is not None:
            action.entered.set()
        if action.gate is not None:
            # The test releases the gate after the newer refresh has adopted.
            if not action.gate.wait(timeout=15):
                raise RuntimeError("scripted gate was never released")
        if action.delay:
            time.sleep(action.delay)

        reply = request.reply()
        reply.header.aa = 1
        if action.rcode == 0:
            for value in action.values:
                reply.add_answer(
                    RR(request.q.qname, QTYPE.TXT,
                       rdata=TXT(txt_chunks(value)), ttl=action.ttl)
                )
        else:
            reply.header.rcode = action.rcode
        return reply


class ScriptedAuthoritative:
    """A real dnslib UDP DNS server whose answers are fully scripted."""

    def __init__(self, node_id: str, script: Optional[ScriptFn] = None) -> None:
        self.node_id = node_id
        self.port = free_port()
        self.lock = threading.Lock()
        self.script: ScriptFn = script or (lambda n, q, i: ScriptedReply())
        self.name_counts: Dict[str, int] = {}
        self.calls: List[dict] = []
        self.resolver = ScriptedResolver(self)
        self.server: Optional[DNSServer] = None

    def start(self) -> "ScriptedAuthoritative":
        self.server = DNSServer(
            self.resolver, address="127.0.0.1", port=self.port, tcp=False,
            logger=DNSLogger(log="-request,-reply,-truncated,-error"),
        )
        self.server.start_thread()
        return self

    def stop(self) -> None:
        if self.server is not None:
            try:
                self.server.stop()
            except Exception:
                pass
            try:
                self.server.server.server_close()
            except Exception:
                pass
            self.server = None

    def restart(self, script: Optional[ScriptFn] = None) -> None:
        self.stop()
        if script is not None:
            self.script = script
        self.start()
        # The socket is bound in DNSServer.__init__; give the thread a beat.
        time.sleep(0.05)

    def call_count(self, name: str) -> int:
        with self.lock:
            return self.name_counts.get(name, 0)

    def set_script(self, script: ScriptFn) -> None:
        self.script = script


class WaveScript:
    """Answer per-name call numbers from a queue of ScriptedReply actions."""

    def __init__(self, side: str) -> None:
        self.side = side
        self.counts: Dict[str, int] = {}
        self.waves: Dict[str, List[ScriptedReply]] = {}

    def set_wave(self, name: str, actions: List[ScriptedReply]) -> None:
        self.waves[name] = actions

    def __call__(self, name: str, qtype: str, idx: int) -> ScriptedReply:
        n = self.counts.get(name, 0) + 1
        self.counts[name] = n
        actions = self.waves.get(name)
        if actions and n <= len(actions):
            return actions[n - 1]
        return ScriptedReply(values=[f"default-{name}-{self.side}-{n}"], ttl=10)


class ForwarderRig:
    def __init__(self, grace: float = 15.0, timeout: float = 1.5, empty_ttl: float = 10.0) -> None:
        self.ns1 = ScriptedAuthoritative("ns1").start()
        self.ns2 = ScriptedAuthoritative("ns2").start()
        self.fwd_port = free_port()
        self.forwarder = Forwarder(
            upstreams=[
                Upstream("ns1", "127.0.0.1", self.ns1.port),
                Upstream("ns2", "127.0.0.1", self.ns2.port),
            ],
            grace_period=grace,
            upstream_timeout=timeout,
            empty_ttl=empty_ttl,
            dns_host="127.0.0.1",
            dns_port=self.fwd_port,
        )
        quiet = DNSLogger(log="-request,-reply,-truncated,-error")
        self.fwd_udp = DNSServer(
            ForwardResolver(self.forwarder), address="127.0.0.1",
            port=self.fwd_port, tcp=False, logger=quiet,
        )
        self.fwd_tcp = DNSServer(
            ForwardResolver(self.forwarder), address="127.0.0.1",
            port=self.fwd_port, tcp=True, logger=quiet,
        )
        self.fwd_udp.start_thread()
        self.fwd_tcp.start_thread()
        self.app = build_app(self.forwarder)
        self.client_cm = TestClient(self.app)
        self.client = self.client_cm.__enter__()

    def close(self) -> None:
        try:
            self.client_cm.__exit__(None, None, None)
        except Exception:
            pass
        for server in (self.fwd_udp, self.fwd_tcp):
            try:
                server.stop()
                server.server.server_close()
            except Exception:
                pass
        self.ns1.stop()
        self.ns2.stop()
        self.forwarder.close()


@pytest.fixture()
def make_rig():
    rigs: List[ForwarderRig] = []

    def _make(**kwargs) -> ForwarderRig:
        rig = ForwarderRig(**kwargs)
        rigs.append(rig)
        return rig

    yield _make
    for rig in reversed(rigs):
        rig.close()


def _constant_script(value: str, ttl: int = 10) -> ScriptFn:
    return lambda name, qtype, idx: ScriptedReply(values=[value], ttl=ttl)


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------
def test_fresh_cache_answers_with_counting_down_ttl_and_one_refresh(make_rig):
    rig = make_rig()
    name = "ttl-down.example.com"
    rig.ns1.set_script(_constant_script("short-v1", ttl=3))
    rig.ns2.set_script(_constant_script("short-v1", ttl=3))

    r1 = dns_query(rig.fwd_port, name)
    assert r1.header.rcode == 0
    assert txt_values(r1) == ["short-v1"]
    ttl1 = txt_ttls(r1)[0]
    assert ttl1 == 3, ttl1
    assert rig.ns1.call_count(name) == 1
    assert rig.ns2.call_count(name) == 1

    # TTL counts down while the entry stays fresh; no upstream re-query.
    time.sleep(1.15)
    r2 = dns_query(rig.fwd_port, name)
    ttl2 = txt_ttls(r2)[0]
    assert 1 <= ttl2 < ttl1, (ttl1, ttl2)
    assert rig.ns1.call_count(name) == 1 and rig.ns2.call_count(name) == 1

    time.sleep(1.15)
    r3 = dns_query(rig.fwd_port, name)
    ttl3 = txt_ttls(r3)[0]
    assert ttl3 < ttl2, (ttl2, ttl3)
    assert ttl3 >= 1
    assert rig.ns1.call_count(name) == 1 and rig.ns2.call_count(name) == 1

    # Past the 3s TTL the next query refreshes and the TTL jumps back to ~3.
    time.sleep(1.15)
    r4 = dns_query(rig.fwd_port, name)
    assert txt_values(r4) == ["short-v1"]
    ttl4 = txt_ttls(r4)[0]
    assert ttl4 >= 2, ttl4
    assert rig.ns1.call_count(name) == 2
    assert rig.ns2.call_count(name) == 2


def test_first_noerror_adopted_empty_clears_and_empty_is_cached(make_rig):
    rig = make_rig()
    name = "adopt-empty.example.com"
    rig.ns1.set_script(_constant_script("from-ns1", ttl=10))
    rig.ns2.set_script(_constant_script("from-ns2", ttl=10))

    r = dns_query(rig.fwd_port, name)
    assert r.header.rcode == 0
    assert txt_values(r) in (["from-ns1"], ["from-ns2"])
    view = rig.forwarder.entry_view(name)
    assert view["values"] in (["from-ns1"], ["from-ns2"])
    assert view["source"] in ("ns1", "ns2")
    assert view["seq"] == 1

    # Both authorities now answer NOERROR with an empty TXT set.
    empty = lambda n, q, i: ScriptedReply(values=[])  # noqa: E731
    rig.ns1.set_script(empty)
    rig.ns2.set_script(empty)
    out = rig.forwarder.refresh(name, reason="test-empty")
    assert out.ok and out.adopted
    assert out.answer is not None and out.answer.is_empty
    view = rig.forwarder.entry_view(name)
    assert view["is_empty"] is True and view["values"] == []

    # A real DNS client sees NOERROR with zero TXT answers.
    r = dns_query(rig.fwd_port, name)
    assert r.header.rcode == 0
    assert txt_values(r) == []

    # The empty answer is cached (empty_ttl=10s): no new upstream calls.
    before = (rig.ns1.call_count(name), rig.ns2.call_count(name))
    dns_query(rig.fwd_port, name)
    dns_query(rig.fwd_port, name)
    after = (rig.ns1.call_count(name), rig.ns2.call_count(name))
    assert after == before, (before, after)

    # Recovery with a value is adopted normally.
    rig.ns1.set_script(_constant_script("recovered", ttl=10))
    rig.ns2.set_script(_constant_script("recovered", ttl=10))
    out = rig.forwarder.refresh(name, reason="test-recover")
    assert out.ok and out.adopted and out.answer.values == ["recovered"]
    assert txt_values(dns_query(rig.fwd_port, name)) == ["recovered"]


def test_dual_outage_grace_ttl0_then_servfail_and_recovery_empty(make_rig):
    # Wide grace window (5s) relative to the 1s TTL and the 0.5s upstream
    # timeouts so the two failed refresh rounds in this test cannot race the
    # boundary; the exhaustion wait below still crosses orig_ttl + grace.
    rig = make_rig(grace=5.0, timeout=0.5, empty_ttl=5.0)
    name = "outage.example.com"
    rig.ns1.set_script(_constant_script("grace-value", ttl=1))
    rig.ns2.set_script(_constant_script("grace-value", ttl=1))

    r = dns_query(rig.fwd_port, name)
    assert txt_values(r) == ["grace-value"]
    assert txt_ttls(r) == [1]

    # Let the original 1s TTL expire.
    time.sleep(1.2)

    # Both authoritative nodes disappear (real socket close -> unreachable).
    rig.ns1.stop()
    rig.ns2.stop()

    # Inside the grace window after TTL expiry: old value at TTL 0.
    r_grace = dns_query(rig.fwd_port, name, timeout=6.0)
    assert r_grace.header.rcode == 0, r_grace.header.rcode
    assert txt_values(r_grace) == ["grace-value"]
    assert txt_ttls(r_grace) == [0], txt_ttls(r_grace)

    meta = rig.forwarder.lookup(name)
    assert meta.rcode == 0
    assert meta.served_from == "stale-grace"
    assert meta.state == "grace"
    assert meta.records[0].ttl == 0

    # Past orig_ttl + grace (1 + 5 = 6s after adoption): SERVFAIL.
    time.sleep(4.6)
    r_fail = dns_query(rig.fwd_port, name, timeout=6.0)
    assert r_fail.header.rcode == 2, r_fail.header.rcode
    assert txt_values(r_fail) == []
    meta_fail = rig.forwarder.lookup(name)
    assert meta_fail.rcode == 2
    assert meta_fail.served_from == "servfail"
    assert meta_fail.state == "grace-exhausted"

    # Nodes come back but their zone is empty (fresh in-memory state): the
    # empty NOERROR must clear the old value.
    empty = lambda n, q, i: ScriptedReply(values=[])  # noqa: E731
    rig.ns1.restart(empty)
    rig.ns2.restart(empty)
    r_empty = dns_query(rig.fwd_port, name, timeout=6.0)
    assert r_empty.header.rcode == 0
    assert txt_values(r_empty) == []
    view = rig.forwarder.entry_view(name)
    assert view["is_empty"] is True and view["values"] == []
    assert view["state"] in ("fresh-empty",)

    # Once the nodes serve a new value again, the forwarder adopts it.
    rig.ns1.set_script(_constant_script("after-empty", ttl=10))
    rig.ns2.set_script(_constant_script("after-empty", ttl=10))
    out = rig.forwarder.refresh(name, reason="recovered-data")
    assert out.ok and out.adopted
    assert txt_values(dns_query(rig.fwd_port, name)) == ["after-empty"]


def test_late_earlier_refresh_cannot_overwrite_newer_value_or_empty(make_rig):
    rig = make_rig(timeout=5.0, grace=5.0, empty_ttl=5.0)

    # ---- variant A: R1 (started first) is slow and returns OLD; R2 later
    # ---- returns NEW and is adopted; R1's late OLD must be discarded.
    vname = "interleave-value.example.com"
    gate_v = threading.Event()
    entered_a = threading.Event()
    entered_b = threading.Event()
    script_a = WaveScript("ns1")
    script_b = WaveScript("ns2")
    script_a.set_wave(vname, [
        ScriptedReply(values=["OLD-VALUE"], ttl=300, gate=gate_v, entered=entered_a),
        ScriptedReply(values=["NEW-VALUE"], ttl=300),
    ])
    script_b.set_wave(vname, [
        ScriptedReply(values=["OLD-VALUE"], ttl=300, gate=gate_v, entered=entered_b),
        ScriptedReply(values=["NEW-VALUE"], ttl=300),
    ])
    rig.ns1.set_script(script_a)
    rig.ns2.set_script(script_b)

    box: dict = {}
    t1 = threading.Thread(
        target=lambda: box.update(r1=rig.forwarder.refresh(vname, reason="r1-earlier"))
    )
    t1.start()
    assert entered_a.wait(5), "ns1 did not receive R1"
    assert entered_b.wait(5), "ns2 did not receive R1"

    # While R1 is parked upstream, an unrelated name must be served at once.
    t0 = time.monotonic()
    other = dns_query(rig.fwd_port, "other-domain.example.com", timeout=5)
    other_elapsed = time.monotonic() - t0
    assert other.header.rcode == 0
    ov = txt_values(other)
    assert any(v.startswith("default-other-domain.example.com") for v in ov), ov
    assert other_elapsed < 3.0, f"other name blocked for {other_elapsed:.2f}s"

    # R2 starts later, gets NEW immediately and wins adoption.
    r2 = rig.forwarder.refresh(vname, reason="r2-later")
    assert r2.ok and r2.adopted is True
    assert r2.answer is not None and r2.answer.values == ["NEW-VALUE"]
    assert rig.forwarder.entry_view(vname)["seq"] == 2

    # Release the slow R1; its OLD answer arrives late and must be rejected.
    gate_v.set()
    t1.join(5)
    assert not t1.is_alive()
    r1 = box["r1"]
    assert r1.ok is True
    assert r1.adopted is False, "late earlier refresh must not be adopted"
    view = rig.forwarder.entry_view(vname)
    assert view["values"] == ["NEW-VALUE"]
    assert any(e["kind"] == "discard_stale" and e["seq"] == 1 for e in view["events"])
    assert txt_values(dns_query(rig.fwd_port, vname)) == ["NEW-VALUE"]

    # ---- variant B: the newer adopted answer is an EMPTY one; the late
    # ---- older refresh carrying a value must not resurrect it.
    ename = "interleave-empty.example.com"
    gate_e = threading.Event()
    ea = threading.Event()
    eb = threading.Event()
    script_a.set_wave(ename, [
        ScriptedReply(values=["OLD-BEFORE-EMPTY"], ttl=300, gate=gate_e, entered=ea),
        ScriptedReply(values=[]),
        ScriptedReply(values=["AFTER-EMPTY"], ttl=300),
    ])
    script_b.set_wave(ename, [
        ScriptedReply(values=["OLD-BEFORE-EMPTY"], ttl=300, gate=gate_e, entered=eb),
        ScriptedReply(values=[]),
        ScriptedReply(values=["AFTER-EMPTY"], ttl=300),
    ])

    box2: dict = {}
    t2 = threading.Thread(
        target=lambda: box2.update(r1=rig.forwarder.refresh(ename, reason="r1-earlier"))
    )
    t2.start()
    assert ea.wait(5) and eb.wait(5)

    r2e = rig.forwarder.refresh(ename, reason="r2-later-empty")
    assert r2e.ok and r2e.adopted
    assert r2e.answer is not None and r2e.answer.is_empty

    gate_e.set()
    t2.join(5)
    assert not t2.is_alive()
    assert box2["r1"].adopted is False
    view_e = rig.forwarder.entry_view(ename)
    assert view_e["is_empty"] is True and view_e["values"] == []
    assert txt_values(dns_query(rig.fwd_port, ename)) == []

    # A subsequent newer value refresh works and is served.
    r3 = rig.forwarder.refresh(ename, reason="r3-after-empty")
    assert r3.ok and r3.adopted and r3.answer.values == ["AFTER-EMPTY"]
    assert txt_values(dns_query(rig.fwd_port, ename)) == ["AFTER-EMPTY"]


def test_api_docs_lookup_returns_real_wire_response_and_config(make_rig):
    rig = make_rig()
    name = "api-docs.example.com"
    rig.ns1.set_script(_constant_script("api-token", ttl=5))
    rig.ns2.set_script(_constant_script("api-token", ttl=5))
    client = rig.client

    # /docs is the Swagger UI the task asks for.
    docs = client.get("/docs")
    assert docs.status_code == 200
    assert "swagger" in docs.text.lower()

    # The dashboard at / references the same API and shows the query box.
    home = client.get("/")
    assert home.status_code == 200
    assert "/api/lookup" in home.text and "TXT" in home.text

    r = client.get("/api/lookup", params={"name": name})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["name"] == name
    assert body["dns"]["rcode"] == 0
    assert body["dns"]["rcode_name"] == "NOERROR"
    assert body["dns"]["flags"]["ra"] == 1
    assert len(body["dns"]["answers"]) == 1
    ans = body["dns"]["answers"][0]
    assert ans["type"] == "TXT" and ans["txt"] == ["api-token"]
    assert 1 <= ans["ttl"] <= 5
    assert body["cache"]["values"] == ["api-token"]
    assert body["cache"]["seq"] == 1
    assert {u["id"] for u in body["upstreams"]} == {"ns1", "ns2"}

    # Second call is served from cache (diagnostic attached to the API qid).
    r2 = client.get("/api/lookup", params={"name": name})
    assert r2.json()["cache"]["served_from"] == "cache"

    # Invalid names are rejected.
    bad = client.get("/api/lookup", params={"name": "bad name"})
    assert bad.status_code == 400

    # Runtime config is adjustable and reflected by /health.
    cfg = client.post("/admin/config", json={"grace_period": 7.5, "empty_ttl": 3.0})
    assert cfg.status_code == 200, cfg.text
    assert cfg.json()["config"]["grace_period"] == 7.5
    health = client.get("/health").json()
    assert health["config"]["grace_period"] == 7.5
    assert health["dns_listen"].endswith(str(rig.fwd_port))

    # Admin force refresh + cache listing + reset.
    rr = client.post("/admin/refresh", json={"name": name})
    assert rr.status_code == 200, rr.text
    assert rr.json()["refresh"]["ok"] is True
    cache = client.get("/api/cache").json()
    assert any(e["name"] == name for e in cache["entries"])
    reset = client.post("/admin/reset")
    assert reset.status_code == 200
    assert client.get("/api/cache").json()["entries"] == []


def test_non_txt_query_is_relayed_to_authoritative(make_rig):
    rig = make_rig()
    name = "a-record.example.com"

    class AResolver(ScriptedResolver):
        def resolve(self, request, handler):
            if request.q.qtype == QTYPE.A:
                reply = request.reply()
                reply.header.aa = 1
                from dnslib import A
                reply.add_answer(RR(request.q.qname, QTYPE.A, rdata=A("192.0.2.10"), ttl=60))
                return reply
            return super().resolve(request, handler)

    rig.ns1.resolver = AResolver(rig.ns1)
    rig.ns2.resolver = AResolver(rig.ns2)
    # Rebuild servers so the new resolver is used.
    rig.ns1.stop()
    rig.ns2.stop()
    rig.ns1.server = DNSServer(rig.ns1.resolver, address="127.0.0.1", port=rig.ns1.port,
                                tcp=False, logger=DNSLogger(log="-error"))
    rig.ns2.server = DNSServer(rig.ns2.resolver, address="127.0.0.1", port=rig.ns2.port,
                                tcp=False, logger=DNSLogger(log="-error"))
    rig.ns1.server.start_thread()
    rig.ns2.server.start_thread()
    time.sleep(0.1)

    reply = dns_query(rig.fwd_port, name, qtype="A")
    assert reply.header.rcode == 0
    from dnslib import QTYPE as QT
    a_rrs = [rr for rr in reply.rr if rr.rtype == QT.A]
    assert len(a_rrs) == 1
    assert str(a_rrs[0].rdata) == "192.0.2.10"
