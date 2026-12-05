"""Planner for ACME DNS-01 TXT records across two authoritative DNS nodes.

Responsibilities
----------------
* Track open certificate orders (order id, validation record name, TXT value).
* Keep each order's TXT value live on *both* authoritative nodes until the
  order is closed -- and keep values shared with other open orders alive even
  when one order closes.
* Publish changes either immediately or after a short coalescing window.
* Report an order as verifiable only when both nodes actually answer DNS
  queries containing that order's value; otherwise name the nodes that lag.
* Tolerate a node push failure: the other node keeps answering from its live
  zone, and ``/retry`` re-publishes the union required by the orders that are
  still open (never stale snapshots).
* Send every push with a monotonically increasing generation; nodes reject
  older generations, so a delayed old update cannot clobber newer records.
"""

from __future__ import annotations

import logging
import os
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import httpx
import uvicorn
from dnslib import DNSRecord, QTYPE
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field, field_validator

log = logging.getLogger("planner")

NAME_RE = re.compile(r"^[a-z0-9_]([a-z0-9_.-]*[a-z0-9_])?$")


def norm_name(name: str) -> str:
    n = name.strip().lower().rstrip(".")
    if not n or not NAME_RE.match(n) or ".." in n:
        raise ValueError(f"invalid DNS record name: {name!r}")
    return n


# --------------------------------------------------------------------------
# Models
# --------------------------------------------------------------------------
class OrderIn(BaseModel):
    order_id: str = Field(min_length=1, max_length=128)
    name: str = Field(min_length=1, max_length=255, description="validation record name, e.g. _acme-challenge.example.com")
    txt_value: str = Field(min_length=1, max_length=1024, description="DNS-01 TXT value")

    @field_validator("name")
    @classmethod
    def _check_name(cls, v: str) -> str:
        return norm_name(v)

    @field_validator("txt_value")
    @classmethod
    def _check_value(cls, v: str) -> str:
        if any(c in v for c in ('"', "\x00", "\r", "\n")):
            raise ValueError("TXT value contains characters not allowed by dnslib")
        return v


class ModeIn(BaseModel):
    mode: str = Field(pattern="^(immediate|coalesced)$")
    coalesce_ms: int = Field(default=250, ge=0, le=5000)


class OrderOut(BaseModel):
    order_id: str
    name: str
    txt_value: str
    status: str
    generation: int
    created_at: float
    closed_at: Optional[float] = None


class NodeObservation(BaseModel):
    seen: bool
    values: List[str] = Field(default_factory=list)
    error: Optional[str] = None


class ReadinessOut(BaseModel):
    order_id: str
    ready: bool
    status: str
    name: str
    value: str
    nodes: Dict[str, NodeObservation]
    missing_nodes: List[str]
    detail: str


class NodePushStatus(BaseModel):
    name: str
    desired: List[str]
    generation: int
    confirmed_generation: Optional[int] = None
    confirmed_values: List[str] = Field(default_factory=list)
    last_error: Optional[str] = None
    last_status: Optional[str] = None
    last_at: Optional[float] = None


class NodeInfo(BaseModel):
    id: str
    api_url: str
    dns: str
    healthy: bool
    last_error: Optional[str] = None
    pushes: List[NodePushStatus] = Field(default_factory=list)


# --------------------------------------------------------------------------
# State
# --------------------------------------------------------------------------
@dataclass
class Order:
    order_id: str
    name: str
    value: str
    status: str = "open"  # open | closed
    generation: int = 0
    created_at: float = field(default_factory=time.time)
    closed_at: Optional[float] = None


@dataclass
class NodeState:
    node_id: str
    api_url: str
    dns_host: str
    dns_port: int
    healthy: bool = True
    last_error: Optional[str] = None
    # name -> (confirmed_values, confirmed_generation)
    confirmed: Dict[str, Tuple[List[str], int]] = field(default_factory=dict)
    # name -> last push result for visibility
    last_push: Dict[str, Dict] = field(default_factory=dict)


class Planner:
    def __init__(
        self,
        nodes: List[NodeState],
        ttl: int = 300,
        mode: str = "immediate",
        coalesce_ms: int = 250,
        push_timeout: float = 3.0,
        dns_timeout: float = 1.5,
    ) -> None:
        self.nodes = {n.node_id: n for n in nodes}
        self.ttl = ttl
        self.mode = mode
        self.default_mode = mode
        self.default_coalesce_ms = coalesce_ms
        self.coalesce_ms = coalesce_ms
        self.push_timeout = push_timeout
        self.dns_timeout = dns_timeout

        self._lock = threading.RLock()
        self.orders: Dict[str, Order] = {}
        self.generation = 0
        # name -> generation of the desired state currently described by
        # self.desired (bumped whenever the union changes)
        self.name_generation: Dict[str, int] = {}
        self.desired: Dict[str, List[str]] = {}
        # names with a desired state not yet successfully confirmed by node
        self._pending_timer: Optional[threading.Timer] = None
        self._publish_events: List[Dict] = []

    # -- desired state -----------------------------------------------------
    def _recompute_desired(self) -> List[str]:
        """Recompute desired zones from *currently open* orders.

        Every open order contributes its value.  Closing one order therefore
        only drops values that no other open order still needs.  Names whose
        last order closed stay in ``desired`` with an empty list so the
        withdrawal is pushed (and not silently forgotten) to both nodes.
        """
        desired: Dict[str, List[str]] = {
            name: [] for name in self.desired  # keep withdrawal markers
        }
        for order in self.orders.values():
            if order.status != "open":
                continue
            desired.setdefault(order.name, []).append(order.value)
        changed = []
        for name, values in desired.items():
            values = sorted(set(values))
            if self.desired.get(name, []) != values:
                self.generation += 1
                self.name_generation[name] = self.generation
                changed.append(name)
            self.desired[name] = values
        return changed

    # -- publishing --------------------------------------------------------
    def _mark_dirty(self, names: List[str]) -> None:
        if not names:
            return
        if self.mode == "immediate":
            self.publish(names)
        else:
            self._schedule_coalesced()

    def _schedule_coalesced(self) -> None:
        delay = self.coalesce_ms / 1000.0
        # Debounce: every new change restarts the window, so a burst that
        # keeps arriving is merged into one push shortly after it settles.
        if self._pending_timer is not None:
            self._pending_timer.cancel()
        timer = threading.Timer(delay, self._flush_coalesced)
        timer.daemon = True
        self._pending_timer = timer
        timer.start()
        log.info("coalescing changes for %.0fms", self.coalesce_ms)

    def _flush_coalesced(self) -> None:
        with self._lock:
            self._pending_timer = None
            self.publish([])  # empty = everything the nodes have not confirmed

    def _names_to_publish(self, only: Optional[List[str]] = None) -> List[str]:
        names = set()
        for name, values in self.desired.items():
            for node in self.nodes.values():
                confirmed_values, confirmed_gen = node.confirmed.get(name, ([], -1))
                if (
                    sorted(confirmed_values) != sorted(values)
                    or confirmed_gen != self.name_generation.get(name, -1)
                ):
                    names.add(name)
                    break
        if only:
            names &= set(only)
        return sorted(names)

    def publish(self, only: Optional[List[str]] = None) -> Dict[str, Dict]:
        """Push pending desired names to both nodes; return per-node results.

        Uses the current desired state, not a captured batch, so retries after
        closes/failures never resurrect withdrawn values.
        """
        with self._lock:
            if not self.nodes:
                return {}
            names = self._names_to_publish(only)
            results: Dict[str, Dict] = {}
            for name in names:
                values = self.desired.get(name, [])
                gen = self.name_generation[name]
                results[name] = {
                    "values": list(values),
                    "generation": gen,
                    "nodes": {},
                }
                for node_id, node in self.nodes.items():
                    outcome = self._push(node, name, values, gen)
                    results[name]["nodes"][node_id] = outcome
                    if outcome["ok"]:
                        node.healthy = True
                        node.last_error = None
                        node.confirmed[name] = (list(values), gen)
                    else:
                        node.healthy = False
                        node.last_error = outcome["error"]
                    node.last_push[name] = {
                        "desired": list(values),
                        "generation": gen,
                        "confirmed_generation": node.confirmed.get(name, ([], -1))[1],
                        "confirmed_values": list(node.confirmed.get(name, ([], -1))[0]),
                        "last_error": outcome["error"],
                        "last_status": outcome["status"],
                        "last_at": time.time(),
                    }
                event = {
                    "at": time.time(),
                    "name": name,
                    "generation": gen,
                    "values": list(values),
                    "nodes": {
                        nid: {
                            "ok": out["ok"],
                            "status": out["status"],
                            "error": out["error"],
                            "confirmed_values": list(
                                self.nodes[nid].confirmed.get(name, ([], -1))[0]
                            ),
                        }
                        for nid, out in results[name]["nodes"].items()
                    },
                }
                self._publish_events.append(event)
                self._publish_events = self._publish_events[-50:]
            if names:
                log.info(
                    "published names=%s generation(s)=%s",
                    names,
                    {n: self.name_generation[n] for n in names},
                )
            return results

    def _push(self, node: NodeState, name: str, values: List[str], gen: int) -> Dict:
        payload = {"name": name, "values": values, "ttl": self.ttl, "generation": gen}
        try:
            r = httpx.post(f"{node.api_url}/zone", json=payload, timeout=self.push_timeout)
            body = {}
            try:
                body = r.json()
            except Exception:
                body = {"raw": r.text}
            if r.status_code in (200, 202):
                status = str(body.get("status", "applied"))
                # 202/deferred means accepted but not yet visible: not confirmed.
                ok = r.status_code == 200 and status in ("applied", "noop")
                return {
                    "ok": ok,
                    "status": status,
                    "error": None if ok else f"deferred (HTTP {r.status_code})",
                }
            return {
                "ok": False,
                "status": str(body.get("status", "failed")),
                "error": f"HTTP {r.status_code}: {body.get('detail', body)}",
            }
        except Exception as exc:  # network error/timeout
            return {"ok": False, "status": "unreachable", "error": f"{type(exc).__name__}: {exc}"}

    # -- DNS observation ---------------------------------------------------
    def query_node(self, node: NodeState, name: str) -> NodeObservation:
        qname = name if name.endswith(".") else name + "."
        try:
            q = DNSRecord.question(qname, "TXT")
            q.header.id = 0
            raw = q.send(node.dns_host, node.dns_port, timeout=self.dns_timeout)
            reply = DNSRecord.parse(raw)
            if reply.header.tc:
                # Truncated UDP answer: the full record set needs TCP.
                raw = q.send(node.dns_host, node.dns_port, tcp=True, timeout=self.dns_timeout)
                reply = DNSRecord.parse(raw)
            values = []
            for rr in reply.rr:
                if rr.rtype != QTYPE.TXT:
                    continue
                values.append(b"".join(rr.rdata.data).decode("utf-8", "replace"))
            return NodeObservation(seen=bool(values), values=sorted(values))
        except Exception as exc:
            return NodeObservation(seen=False, error=f"{type(exc).__name__}: {exc}")

    def readiness(self, order_id: str) -> ReadinessOut:
        with self._lock:
            order = self.orders.get(order_id)
            if order is None:
                raise KeyError(order_id)
            # Query what the nodes actually serve right now.  In coalesced
            # mode this deliberately does not force a pending publish: the
            # answer must reflect what ACME would see, not what we wish were
            # true.
            status = order.status
            name, value = order.name, order.value
            obs = {nid: self.query_node(n, name) for nid, n in self.nodes.items()}
            missing = [nid for nid, o in obs.items() if value not in o.values]
            # DNS is the source of truth: if a node serves exactly the desired
            # set, treat the push as confirmed without resending.
            desired = sorted(self.desired.get(name, []))
            for nid, o in obs.items():
                node = self.nodes[nid]
                if not o.error and sorted(o.values) == desired:
                    node.confirmed[name] = (
                        desired,
                        self.name_generation.get(name, -1),
                    )
                    # DNS proves this node has converged, even if the last
                    # push response looked like a failure (e.g. deferred).
                    if not node.healthy:
                        node.healthy = True
                        node.last_error = None
            if status != "open":
                still = [nid for nid, o in obs.items() if value in o.values]
                ready = False
                detail = (
                    "order is closed; not verifiable"
                    + (
                        f"; value still present on {', '.join(still)} "
                        "(shared with another open order)"
                        if still
                        else "; value withdrawn"
                    )
                )
            elif not missing:
                ready = True
                detail = "all authoritative nodes serve the TXT value"
            else:
                ready = False
                parts = []
                for nid in missing:
                    o = obs[nid]
                    if o.error:
                        parts.append(f"{nid} unreachable ({o.error})")
                    elif not o.values:
                        parts.append(f"{nid} has no TXT record for {name}")
                    else:
                        parts.append(f"{nid} has {o.values} but not the order value")
                detail = "not verifiable: " + "; ".join(parts)
            return ReadinessOut(
                order_id=order_id,
                ready=ready,
                status=status,
                name=name,
                value=value,
                nodes=obs,
                missing_nodes=missing,
                detail=detail,
            )

    # -- operations --------------------------------------------------------
    def add_order(self, order_id: str, name: str, value: str) -> Tuple[Order, bool]:
        name = norm_name(name)
        with self._lock:
            existing = self.orders.get(order_id)
            if existing is not None:
                if existing.name == name and existing.value == value and existing.status == "open":
                    return existing, False
                raise ValueError(
                    f"order {order_id!r} already exists with different data or is closed"
                )
            order = Order(order_id=order_id, name=name, value=value, generation=0)
            self.orders[order_id] = order
            changed = self._recompute_desired()
            order.generation = self.name_generation.get(name, self.generation)
            self._mark_dirty(changed)
            return order, True

    def close_order(self, order_id: str) -> Order:
        with self._lock:
            order = self.orders.get(order_id)
            if order is None:
                raise KeyError(order_id)
            if order.status == "closed":
                return order
            order.status = "closed"
            order.closed_at = time.time()
            changed = self._recompute_desired()
            self._mark_dirty(changed)
            return order

    def retry(self) -> Dict[str, Dict]:
        """Re-publish whatever currently open orders need, to every node.

        Content comes from the live open-order set, so a retry after a close
        cannot resurrect a withdrawn value.  A fresh, higher generation is
        used so nodes accept it; reusing an older generation would be
        rejected as stale.  Pushing both nodes is cheap and lets the healthy
        node re-confirm too.
        """
        with self._lock:
            self._recompute_desired()
            self.generation += 1
            for name in self.desired:
                self.name_generation[name] = self.generation
            for node in self.nodes.values():
                node.confirmed.clear()
            return self.publish([])

    def set_mode(self, mode: str, coalesce_ms: int) -> None:
        with self._lock:
            self.mode = mode
            self.coalesce_ms = coalesce_ms
            if self._pending_timer is not None:
                self._pending_timer.cancel()
                self._pending_timer = None
            self.publish([])

    # -- views -------------------------------------------------------------
    def order_view(self, order: Order) -> OrderOut:
        return OrderOut(
            order_id=order.order_id,
            name=order.name,
            txt_value=order.value,
            status=order.status,
            generation=order.generation,
            created_at=order.created_at,
            closed_at=order.closed_at,
        )

    def state_view(self) -> Dict:
        with self._lock:
            nodes = []
            for nid, n in self.nodes.items():
                pushes = []
                for name, last in sorted(n.last_push.items()):
                    pushes.append(
                        NodePushStatus(
                            name=name,
                            desired=list(last["desired"]),
                            generation=last["generation"],
                            confirmed_generation=last["confirmed_generation"],
                            confirmed_values=list(last["confirmed_values"]),
                            last_error=last["last_error"],
                            last_status=last["last_status"],
                            last_at=last["last_at"],
                        )
                    )
                nodes.append(
                    NodeInfo(
                        id=nid,
                        api_url=n.api_url,
                        dns=f"{n.dns_host}:{n.dns_port}",
                        healthy=n.healthy,
                        last_error=n.last_error,
                        pushes=pushes,
                    )
                )
            return {
                "mode": self.mode,
                "coalesce_ms": self.coalesce_ms,
                "ttl": self.ttl,
                "generation": self.generation,
                "desired": {
                    name: {"values": vals, "generation": self.name_generation[name]}
                    for name, vals in self.desired.items()
                },
                "orders": [self.order_view(o).model_dump() for o in self.orders.values()],
                "nodes": [n.model_dump() for n in nodes],
                "pending_coalesce": self._pending_timer is not None,
                "publish_events": self._publish_events[-20:],
            }


# --------------------------------------------------------------------------
# App wiring
# --------------------------------------------------------------------------
def build_planner_from_env() -> Planner:
    def node_state(idx: int, default_api: str, default_dns: str) -> NodeState:
        node_id = os.environ.get(f"NODE{idx}_ID", f"ns{idx}")
        api_url = os.environ.get(f"NODE{idx}_API", default_api).rstrip("/")
        dns = os.environ.get(f"NODE{idx}_DNS", default_dns)
        host, _, port = dns.partition(":")
        return NodeState(
            node_id=node_id,
            api_url=api_url,
            dns_host=host or "127.0.0.1",
            dns_port=int(port or "53"),
        )

    return Planner(
        nodes=[
            node_state(1, "http://127.0.0.1:8053", "127.0.0.1:5301"),
            node_state(2, "http://127.0.0.1:8054", "127.0.0.1:5302"),
        ],
        ttl=int(os.environ.get("ZONE_TTL", "300")),
        mode=os.environ.get("PUBLISH_MODE", "immediate"),
        coalesce_ms=int(os.environ.get("COALESCE_MS", "250")),
        push_timeout=float(os.environ.get("PUSH_TIMEOUT", "3")),
        dns_timeout=float(os.environ.get("DNS_TIMEOUT", "1.5")),
    )


def build_app(planner: Planner) -> FastAPI:
    app = FastAPI(title="acme-dns01-planner")

    @app.get("/health")
    def health():
        return {"ok": True, "mode": planner.mode, "orders": len(planner.orders)}

    @app.post("/orders", response_model=OrderOut, status_code=201)
    def create_order(body: OrderIn):
        try:
            order, created = planner.add_order(body.order_id, body.name, body.txt_value)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        if not created:
            # Idempotent re-registration of an open, identical order.
            from fastapi.responses import JSONResponse

            return JSONResponse(
                status_code=200, content=planner.order_view(order).model_dump()
            )
        return planner.order_view(order)

    @app.get("/orders", response_model=List[OrderOut])
    def list_orders(status: Optional[str] = Query(default=None)):
        with planner._lock:
            return [
                planner.order_view(o)
                for o in planner.orders.values()
                if status is None or o.status == status
            ]

    @app.get("/orders/{order_id}", response_model=OrderOut)
    def get_order(order_id: str):
        with planner._lock:
            order = planner.orders.get(order_id)
        if order is None:
            raise HTTPException(status_code=404, detail=f"unknown order {order_id}")
        return planner.order_view(order)

    @app.get("/orders/{order_id}/readiness", response_model=ReadinessOut)
    def readiness(order_id: str):
        try:
            return planner.readiness(order_id)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"unknown order {order_id}")

    @app.post("/orders/{order_id}/close")
    def close_order(order_id: str):
        try:
            order = planner.close_order(order_id)
        except KeyError:
            raise HTTPException(status_code=404, detail=f"unknown order {order_id}")
        with planner._lock:
            return {
                "order": planner.order_view(order).model_dump(),
                "desired": {
                    name: vals for name, vals in planner.desired.items()
                },
                "publish": planner._publish_events[-5:],
            }

    @app.delete("/orders/{order_id}", response_model=dict)
    def close_order_delete(order_id: str):
        return close_order(order_id)

    @app.post("/retry")
    def retry(node: Optional[str] = Query(default=None)):
        if node is not None and node not in planner.nodes:
            raise HTTPException(status_code=404, detail=f"unknown node {node}")
        results = planner.retry()
        # ``node`` is accepted for callers that want to report which node
        # they are healing; reconciliation always targets both nodes so the
        # pair converges.
        return {
            "retried": results,
            "healed_node": node,
            "state": planner.state_view(),
        }

    @app.post("/publish")
    def publish():
        return planner.publish([])

    @app.post("/mode")
    def set_mode(body: ModeIn):
        planner.set_mode(body.mode, body.coalesce_ms)
        return {"mode": planner.mode, "coalesce_ms": planner.coalesce_ms}

    @app.post("/admin/reset")
    def reset():
        """Demo/test only: forget orders and per-node confirmation state."""
        with planner._lock:
            if planner._pending_timer is not None:
                planner._pending_timer.cancel()
                planner._pending_timer = None
            planner.orders.clear()
            planner.desired.clear()
            planner.name_generation.clear()
            planner._publish_events.clear()
            planner.generation = 0
            planner.mode = planner.default_mode
            planner.coalesce_ms = planner.default_coalesce_ms
            for node in planner.nodes.values():
                node.confirmed.clear()
                node.last_push.clear()
                node.healthy = True
                node.last_error = None
        return {"ok": True, "state": planner.state_view()}

    @app.get("/state")
    def state():
        return planner.state_view()

    @app.get("/nodes", response_model=List[NodeInfo])
    def nodes():
        return planner.state_view()["nodes"]

    return app


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s planner %(levelname)s %(message)s"
    )
    planner = build_planner_from_env()
    log.info(
        "planner nodes=%s mode=%s ttl=%s",
        [(n.node_id, n.api_url, f"{n.dns_host}:{n.dns_port}") for n in planner.nodes.values()],
        planner.mode,
        planner.ttl,
    )
    uvicorn.run(
        build_app(planner),
        host=os.environ.get("PLANNER_HOST", "0.0.0.0"),
        port=int(os.environ.get("PLANNER_PORT", "8000")),
        log_level="warning",
    )


if __name__ == "__main__":
    main()
