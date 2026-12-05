"""End-to-end behaviour tests over real HTTP + real DNS sockets."""

from __future__ import annotations

import time

import httpx


def _dns_values(node_rig, name: str) -> list[str]:
    from dnslib import DNSRecord, QTYPE

    q = DNSRecord.question(name, "TXT")
    raw = q.send("127.0.0.1", node_rig.dns_port, timeout=1.0)
    reply = DNSRecord.parse(raw)
    return sorted(
        b"".join(rr.rdata.data).decode() for rr in reply.rr if rr.rtype == QTYPE.TXT
    )


def _add(client, order_id, name, value):
    r = client.post(
        "/orders",
        json={"order_id": order_id, "name": name, "txt_value": value},
    )
    assert r.status_code == 201, r.text
    return r.json()


def _ready(client, order_id):
    r = client.get(f"/orders/{order_id}/readiness")
    assert r.status_code == 200, r.text
    return r.json()


def _wait_until(predicate, timeout=3.0, interval=0.05):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    return last


def test_same_name_two_orders_values_survive_until_both_close(rig):
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.example.com"
    _add(client, "o1", name, "value-one")
    _add(client, "o2", name, "value-two")

    assert _dns_values(ns1, name) == ["value-one", "value-two"]
    assert _dns_values(ns2, name) == ["value-one", "value-two"]

    for oid, val in (("o1", "value-one"), ("o2", "value-two")):
        r = _ready(client, oid)
        assert r["ready"] is True, r
        assert r["missing_nodes"] == []

    # Closing o1 must leave o2's value in place on both nodes.
    r = client.post("/orders/o1/close")
    assert r.status_code == 200, r.text
    assert _dns_values(ns1, name) == ["value-two"]
    assert _dns_values(ns2, name) == ["value-two"]

    r = _ready(client, "o2")
    assert r["ready"] is True, r
    assert _ready(client, "o1")["ready"] is False

    # Closing the last order withdraws the value everywhere.
    r = client.post("/orders/o2/close")
    assert r.status_code == 200, r.text
    assert _dns_values(ns1, name) == []
    assert _dns_values(ns2, name) == []


def test_readiness_names_the_lagging_node(rig):
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.desync.example.com"
    _add(client, "d1", name, "sync-value")
    assert _dns_values(ns1, name) == ["sync-value"]
    assert _dns_values(ns2, name) == ["sync-value"]

    # ns2 starts lagging every future push by 400ms.
    ns2.inject_delay(400)
    _add(client, "d2", name, "new-value")
    # ns1 got it immediately, ns2 has not applied yet.
    assert _dns_values(ns1, name) == ["new-value", "sync-value"]
    assert _dns_values(ns2, name) == ["sync-value"]

    r = _ready(client, "d2")
    assert r["ready"] is False, r
    assert r["missing_nodes"] == ["ns2"], r
    assert "ns2" in r["detail"]

    # ns1's copy is already live, and readiness must confirm that for ns1.
    assert r["nodes"]["ns1"]["seen"] is True
    assert r["nodes"]["ns2"]["seen"] is True  # it has an old value, not the order value

    # After the delay elapses, ns2 catches up and readiness flips.
    r = _wait_until(
        lambda: (_ready(client, "d2") if _dns_values(ns2, name) == ["new-value", "sync-value"] else None)
    )
    assert r is not None
    r = _ready(client, "d2")
    assert r["ready"] is True, r
    assert r["missing_nodes"] == []


def test_node_failure_leaves_other_node_serving_then_retry_heals(rig):
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.failover.example.com"
    _add(client, "f0", name, "base-value")

    # ns2 rejects all further pushes (503).
    ns2.inject_fail(after=0)
    _add(client, "f1", name, "new-value")

    # ns1 took the update; ns2 did not.  ns1 keeps answering.
    assert _dns_values(ns1, name) == ["base-value", "new-value"]
    assert _dns_values(ns2, name) == ["base-value"]

    r = _ready(client, "f1")
    assert r["ready"] is False
    assert r["missing_nodes"] == ["ns2"]
    assert r["nodes"]["ns1"]["seen"] is True

    # Other still-open orders' values must not disappear because of the failure.
    r = _ready(client, "f0")
    assert r["ready"] is True

    # Heal ns2 and retry: the union of *currently open* orders is re-pushed.
    ns2.inject_fail(after=-1)
    time.sleep(0.05)
    r = client.post("/retry")
    assert r.status_code == 200, r.text
    assert _dns_values(ns2, name) == ["base-value", "new-value"]

    assert _ready(client, "f1")["ready"] is True
    assert _ready(client, "f0")["ready"] is True


def test_retry_after_close_does_not_resurrect_withdrawn_value(rig):
    """A retry must send current open-order state, not a stale batch."""
    ns1, ns2, client = rig["ns1"], rig["ns2"], rig["client"]
    name = "_acme-challenge.retry.example.com"
    _add(client, "r1", name, "r1-value")
    _add(client, "r2", name, "r2-value")

    ns2.inject_fail(after=0)
    client.post("/orders/r1/close")  # ns2 cannot receive the withdrawal
    assert _dns_values(ns1, name) == ["r2-value"]
    assert _dns_values(ns2, name) == ["r1-value", "r2-value"]

    ns2.inject_fail(after=-1)
    r = client.post("/retry")
    assert r.status_code == 200, r.text
    # Retry reflects only r2 (r1 is closed), so r1's value is gone on ns2.
    assert _dns_values(ns2, name) == ["r2-value"]
    assert _ready(client, "r2")["ready"] is True


def test_late_old_update_cannot_overwrite_newer(rig):
    """Delayed push of an old generation loses to the newer record."""
    ns2 = rig["ns2"]
    name = "_acme-challenge.ordering.example.com"

    def push(values, gen):
        return httpx.post(
            f"{ns2.api_url}/zone",
            json={"name": name, "values": values, "ttl": 300, "generation": gen},
            timeout=2,
        ).json()

    assert push(["old-a", "old-b"], 1)["status"] == "applied"
    assert push(["new-a"], 2)["status"] == "applied"
    # Late delivery of generation 1 must be rejected.
    late = push(["old-a", "old-b"], 1)
    assert late["status"] == "stale", late
    values = _dns_values(ns2, name)
    assert values == ["new-a"], values


def test_late_old_update_via_delayed_node_socket(rig):
    """Same guard, exercised through the node's real delayed-apply path."""
    ns2 = rig["ns2"]
    name = "_acme-challenge.delayed-old.example.com"

    def push(values, gen):
        return httpx.post(
            f"{ns2.api_url}/zone",
            json={"name": name, "values": values, "ttl": 300, "generation": gen},
            timeout=2,
        )

    # Defer gen 1 by 300ms, then apply gen 2 immediately.
    ns2.inject_delay(300)
    assert push(["v1"], 1).status_code == 202
    ns2.inject_delay(0)
    assert push(["v2"], 2).json()["status"] == "applied"

    values = _wait_until(lambda: _dns_values(ns2, name) == ["v2"] and _dns_values(ns2, name))
    # Let the deferred gen-1 timer fire and be rejected; the record stays v2.
    time.sleep(0.45)
    values = _dns_values(ns2, name)
    assert values == ["v2"], values


def test_coalesced_mode_publishes_batch_and_reflects_reality(rig):
    ns1, ns2, client, planner = rig["ns1"], rig["ns2"], rig["client"], rig["planner"]
    name = "_acme-challenge.batch.example.com"

    r = client.post("/mode", json={"mode": "coalesced", "coalesce_ms": 300})
    assert r.status_code == 200, r.text

    _add(client, "b1", name, "batch-1")
    _add(client, "b2", name, "batch-2")
    _add(client, "b3", name, "batch-3")

    # Before the window closes nothing has been pushed.
    assert _dns_values(ns1, name) == []
    assert _dns_values(ns2, name) == []
    r = _ready(client, "b1")
    assert r["ready"] is False
    assert set(r["missing_nodes"]) == {"ns1", "ns2"}

    want = ["batch-1", "batch-2", "batch-3"]
    assert _wait_until(lambda: _dns_values(ns1, name) == want), _dns_values(ns1, name)
    assert _wait_until(lambda: _dns_values(ns2, name) == want), _dns_values(ns2, name)
    for oid in ("b1", "b2", "b3"):
        assert _ready(client, oid)["ready"] is True

    # One coalesced publish event carries all three values.
    events = [e for e in planner._publish_events if e["name"] == name]
    assert len({e["generation"] for e in events}) >= 1
    last = events[-1]
    assert last["values"] == ["batch-1", "batch-2", "batch-3"]

    # Back to immediate mode.
    r = client.post("/mode", json={"mode": "immediate", "coalesce_ms": 300})
    assert r.status_code == 200, r.text


def test_close_keeps_shared_value_and_reports_node_status(rig):
    ns1, client = rig["ns1"], rig["client"]
    name = "_acme-challenge.shared.example.com"
    _add(client, "s1", name, "shared")
    _add(client, "s2", name, "unique-2")

    client.post("/orders/s2/close")
    assert _dns_values(ns1, name) == ["shared"]
    r = _ready(client, "s1")
    assert r["ready"] is True, r

    state = client.get("/state").json()
    assert state["desired"][name]["values"] == ["shared"]
    assert all(n["healthy"] for n in state["nodes"])


def test_idempotent_order_and_conflict(rig):
    client = rig["client"]
    name = "_acme-challenge.idem.example.com"
    payload = {"order_id": "i1", "name": name, "txt_value": "v1"}
    r1 = client.post("/orders", json=payload)
    r2 = client.post("/orders", json=payload)
    assert r1.status_code == 201
    assert r2.status_code == 200
    r3 = client.post(
        "/orders", json={"order_id": "i1", "name": name, "txt_value": "different"}
    )
    assert r3.status_code == 409


def test_state_endpoint_exposes_desired_and_events(rig):
    client = rig["client"]
    name = "_acme-challenge.state.example.com"
    _add(client, "st1", name, "state-v1")
    state = client.get("/state").json()
    assert state["orders"][0]["order_id"] == "st1"
    assert state["desired"][name]["values"] == ["state-v1"]
    assert state["desired"][name]["generation"] > 0
    assert state["publish_events"], "publish events should be recorded"
    assert state["publish_events"][-1]["nodes"]["ns1"]["ok"] is True


def test_truncated_udp_answer_falls_back_to_tcp(rig):
    """A name with many values overflows 512 bytes; the planner must still
    see the whole set via TCP and report readiness correctly."""
    from app.dns_node import ZoneResolver

    ns1 = rig["ns1"]
    resolver = ZoneResolver(ns1.store)

    class UdpHandler:
        protocol = "udp"

    class TcpHandler:
        protocol = "tcp"

    from dnslib import DNSRecord

    q = DNSRecord.question("_acme-challenge.big.example.com", "TXT")
    big = [f"{i:03d}-" + "x" * 40 for i in range(12)]
    ns1.store.apply("_acme-challenge.big.example.com", big, 300, 99)

    udp_reply = resolver.resolve(q, UdpHandler())
    assert udp_reply.header.tc == 1, "oversized UDP answer must set TC"
    assert udp_reply.rr == []

    tcp_reply = resolver.resolve(q, TcpHandler())
    assert tcp_reply.header.tc == 0
    assert len(tcp_reply.rr) == len(big)

    # And the planner's own query path handles the truncation.
    planner = rig["planner"]
    obs = planner.query_node(ns1.state(), "_acme-challenge.big.example.com")
    assert obs.error is None, obs.error
    assert sorted(obs.values) == sorted(big)
