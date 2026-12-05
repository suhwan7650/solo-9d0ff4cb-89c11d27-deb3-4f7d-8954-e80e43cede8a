"""One authoritative DNS node backed by dnslib.

The node keeps its own in-memory TXT zone.  The planner pushes desired record
sets to it over ``POST /zone``; ACME clients read them over real DNS.  The two
nodes keep *separate* state on purpose: one can lag or fail while the other
still answers.
"""

from __future__ import annotations

import argparse
import logging
import os
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple

import uvicorn
from dnslib import QTYPE, RR, TXT
from dnslib.server import BaseResolver, DNSLogger, DNSServer
from fastapi import FastAPI
from pydantic import BaseModel, Field

log = logging.getLogger("dns_node")


def txt_chunks(value: str) -> List[bytes]:
    """Split a TXT value into <=255-byte chunks; readers concatenate them."""
    raw = value.encode("utf-8")
    if not raw:
        return [b""]
    return [raw[i : i + 255] for i in range(0, len(raw), 255)]


class ZoneStore:
    """TXT records for one node.

    Records stay in the authoritative zone until a push replaces or withdraws
    them; the TTL is only what we tell resolvers to cache.  Every mutation
    carries the planner's ``generation``.  A push older than the newest one
    applied *for the same name* is rejected, so a delayed old update can never
    overwrite a newer record -- while unrelated names stay independent.
    """

    def __init__(self, node: str, default_ttl: int = 60) -> None:
        self.node = node
        self.default_ttl = default_ttl
        self._lock = threading.RLock()
        self._tx: Dict[str, Dict[str, int]] = {}  # name -> {value: generation}
        self._name_gen: Dict[str, int] = {}       # name -> newest applied gen
        self._name_ttl: Dict[str, int] = {}        # name -> TTL from latest push
        self.last_generation: int = -1
        self.version: int = 0

    @staticmethod
    def norm(name: str) -> str:
        n = name.strip().lower().rstrip(".")
        return n + "."

    def entries(self, name: str) -> List[Tuple[str, int]]:
        """Return ``(value, ttl)`` for a name, in stable order.

        The TTL is the one carried by the latest push for that name (the
        planner/sample may request a short TTL for a demo name); names never
        pushed with an explicit TTL fall back to the node default.
        """
        name = self.norm(name)
        with self._lock:
            ttl = self._name_ttl.get(name, self.default_ttl)
            return sorted(
                ((v, ttl) for v in self._tx.get(name, {})),
                key=lambda item: item[0],
            )

    def values(self, name: str) -> List[str]:
        return [v for v, _ in self.entries(name)]

    def snapshot(self) -> Dict[str, List[str]]:
        with self._lock:
            return {name: sorted(vals) for name, vals in self._tx.items() if vals}

    def apply(self, name: str, values: List[str], ttl: int, generation: int) -> str:
        """Make ``values`` the complete record set for ``name``.

        Returns ``"applied"``, ``"stale"`` or ``"noop"``.  Values absent from
        the incoming set are removed, which is how closed orders' tokens are
        retired without touching values other open orders still need (the
        planner sends the union of the open orders' values).
        """
        name = self.norm(name)
        with self._lock:
            newest = self._name_gen.get(name, -1)
            if generation < newest:
                log.info(
                    "node=%s REJECT stale push name=%s gen=%s < current=%s",
                    self.node,
                    name,
                    generation,
                    newest,
                )
                return "stale"
            values = sorted(set(values))
            current = self._tx.get(name, {})
            unchanged = sorted(current) == values
            self._name_ttl[name] = max(1, int(ttl))
            if values:
                self._tx[name] = {v: generation for v in values}
            else:
                self._tx.pop(name, None)
            self._name_gen[name] = generation
            self.last_generation = max(self.last_generation, generation)
            self.version += 1
            log.info(
                "node=%s applied %s=%r ttl=%s gen=%s (changed=%s)",
                self.node,
                name,
                values,
                ttl,
                generation,
                not unchanged,
            )
            return "applied" if not unchanged else "noop"


class ZoneResolver(BaseResolver):
    def __init__(self, store: ZoneStore, delay_provider: Optional[Callable[[], float]] = None) -> None:
        self.store = store
        # Returns the DNS response delay in milliseconds (demo/test hook).
        # The delay is applied *after* the reply is built, so a query that
        # was in flight when the zone changed still carries the old answer --
        # exactly what the forwarder's late-refresh interleaving test needs.
        self.delay_provider = delay_provider

    def resolve(self, request, handler):
        reply = request.reply()
        reply.header.aa = 1
        if request.q.qtype == QTYPE.TXT:
            name = str(request.q.qname)
            for value, ttl in self.store.entries(name):
                reply.add_answer(
                    RR(request.q.qname, QTYPE.TXT, rdata=TXT(txt_chunks(value)), ttl=ttl)
                )
        # ACME clients retry over TCP when TC is set, so a record set that
        # cannot fit in a 512-byte UDP answer is not silently cut off.
        if getattr(handler, "protocol", "udp") == "udp" and len(reply.pack()) > 512:
            reply = request.reply()
            reply.header.aa = 1
            reply.header.tc = 1
        delay_ms = self.delay_provider() if self.delay_provider is not None else 0
        if delay_ms and delay_ms > 0:
            time.sleep(max(0.0, float(delay_ms)) / 1000.0)
        return reply


class UpdateIn(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    values: List[str] = Field(default_factory=list)
    ttl: int = Field(default=60, ge=1, le=3600)
    generation: int = Field(ge=0)


class UpdateOut(BaseModel):
    node: str
    status: str
    version: int
    values: List[str]


def build_app(store: ZoneStore) -> FastAPI:
    app = FastAPI(title=f"dns-node-{store.node}")
    # Demo/test hooks.  ``fail_after=-1`` disables failure injection; any
    # non-negative value means "fail every push once this many have been
    # accepted" (0 = fail the very next push).  ``delay_ms`` defers applying
    # the push, which is how we demonstrate ns1/ns2 desync and the rejection
    # of late updates.
    app.state.fail_after = -1
    app.state.push_count = 0
    app.state.delay_ms = 0
    app.state.dns_delay_ms = 0

    @app.get("/health")
    def health():
        return {
            "node": store.node,
            "ok": True,
            "version": store.version,
            "last_generation": store.last_generation,
            "names": len(store.snapshot()),
            "pushing_enabled": app.state.fail_after < 0
            or app.state.push_count <= app.state.fail_after,
            "delay_ms": app.state.delay_ms,
            "dns_delay_ms": app.state.dns_delay_ms,
        }

    @app.get("/zone")
    def read_zone():
        return {
            "node": store.node,
            "version": store.version,
            "last_generation": store.last_generation,
            "zones": store.snapshot(),
        }

    @app.post("/zone", response_model=UpdateOut, responses={503: {"model": UpdateOut}})
    def update(body: UpdateIn):
        app.state.push_count += 1
        if app.state.fail_after >= 0 and app.state.push_count > app.state.fail_after:
            log.warning(
                "node=%s INJECTED FAILURE on push #%s (fail_after=%s)",
                store.node,
                app.state.push_count,
                app.state.fail_after,
            )
            from fastapi.responses import JSONResponse

            return JSONResponse(
                status_code=503,
                content=UpdateOut(
                    node=store.node,
                    status="failed",
                    version=store.version,
                    values=store.values(body.name),
                ).model_dump(),
            )

        if app.state.delay_ms > 0:
            from fastapi.responses import JSONResponse

            def apply_later() -> None:
                result = store.apply(body.name, body.values, body.ttl, body.generation)
                log.info(
                    "node=%s deferred push gen=%s -> %s",
                    store.node,
                    body.generation,
                    result,
                )

            timer = threading.Timer(app.state.delay_ms / 1000.0, apply_later)
            timer.daemon = True
            timer.start()
            log.info(
                "node=%s DEFERRED push name=%s gen=%s by %sms",
                store.node,
                body.name,
                body.generation,
                app.state.delay_ms,
            )
            return JSONResponse(
                status_code=202,
                content=UpdateOut(
                    node=store.node,
                    status="deferred",
                    version=store.version,
                    values=store.values(body.name),
                ).model_dump(),
            )

        status = store.apply(body.name, body.values, body.ttl, body.generation)
        return UpdateOut(
            node=store.node,
            status=status,
            version=store.version,
            values=store.values(body.name),
        )

    @app.post("/admin/fail")
    def set_failure(after: int = -1):
        """Inject failures after N accepted pushes; -1 disables the hook."""
        app.state.fail_after = after
        app.state.push_count = 0
        return {"node": store.node, "fail_after": app.state.fail_after}

    @app.post("/admin/delay")
    def set_delay(ms: int = 0):
        """Defer applying subsequent pushes by ``ms`` milliseconds."""
        app.state.delay_ms = max(0, ms)
        return {"node": store.node, "delay_ms": app.state.delay_ms}

    @app.post("/admin/dns-delay")
    def set_dns_delay(ms: int = 0):
        """Delay every DNS reply by ``ms`` milliseconds (demo/test hook).

        The delay is inserted after the answer is built, so an in-flight
        query keeps the record set it read when it started -- used to
        reproduce a slow authoritative node whose old refresh comes back
        after a newer refresh was already adopted by the forwarder.
        """
        app.state.dns_delay_ms = max(0, min(ms, 10000))
        return {"node": store.node, "dns_delay_ms": app.state.dns_delay_ms}

    @app.post("/admin/reset")
    def reset():
        """Demo/test only: clear the zone and the failure/delay hooks."""
        with store._lock:
            store._tx.clear()
            store._name_gen.clear()
            store._name_ttl.clear()
            store.last_generation = -1
            store.version = 0
        app.state.fail_after = -1
        app.state.push_count = 0
        app.state.delay_ms = 0
        app.state.dns_delay_ms = 0
        return {"node": store.node, "ok": True}

    return app


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--node", default=os.environ.get("NODE_NAME", "ns1"))
    parser.add_argument("--dns-port", type=int, default=int(os.environ.get("DNS_PORT", "53")))
    parser.add_argument("--api-port", type=int, default=int(os.environ.get("API_PORT", "8053")))
    parser.add_argument("--ttl", type=int, default=int(os.environ.get("ZONE_TTL", "60")))
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s node={args.node} %(levelname)s %(message)s",
    )

    store = ZoneStore(args.node, args.ttl)
    app = build_app(store)
    resolver = ZoneResolver(store, delay_provider=lambda: app.state.dns_delay_ms)
    quiet = DNSLogger(log="-request,-reply,-truncated,-error")
    servers = [
        DNSServer(resolver, address="0.0.0.0", port=args.dns_port, tcp=False, logger=quiet),
        DNSServer(resolver, address="0.0.0.0", port=args.dns_port, tcp=True, logger=quiet),
    ]
    for s in servers:
        s.start_thread()

    log.info("node=%s dns=:%s api=:%s", args.node, args.dns_port, args.api_port)
    uvicorn.run(app, host="0.0.0.0", port=args.api_port, log_level="warning")


if __name__ == "__main__":
    main()
