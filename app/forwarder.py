"""Local TXT caching forwarder in front of the two authoritative DNS nodes.

The forwarder is the only DNS resolver a renewal client talks to.  It serves
TXT records from an in-memory cache and *only* ever queries the two existing
authoritative nodes (``ns1``/``ns2``) -- never the system resolver or any
public resolver.

Semantics (all exercised by ``tests/test_forwarder.py``)
-------------------------------------------------------
* **Fresh cache**: a TXT answer adopted from an upstream is served directly.
  Each wire TTL is the original TTL minus elapsed time, so the TTL counts
  down on every query.
* **Refreshing**: when an entry is cold or past its TTL the forwarder fans
  out a TXT query to both upstreams concurrently.  The first response with
  RCODE NOERROR is adopted -- a non-empty answer stores the TXT set; an
  empty NOERROR stores an explicit empty answer and drops the old value.
* **Both upstreams fail**: if the last adopted value is non-empty and the
  query is within ``grace_period`` after the original TTL expiry, the old
  value is returned with TTL 0.  Past the grace window (or with no old
  value) the forwarder returns SERVFAIL.
* **Out-of-order refreshes**: every refresh for a name gets a monotonic
  per-name token at start.  A result is adopted only if its token is not
  older than the newest adopted token for that name.  Thus a refresh that
  was started earlier but returns late can never replace a newer adopted
  answer -- including a newer *empty* answer.
* **Concurrency**: DNS requests are handled on dnslib's threaded servers
  and upstream waits run on a thread pool; a slow or down upstream for one
  name never blocks queries for other names.

The HTTP plane (FastAPI) exposes ``/docs`` (Swagger UI), a small dashboard at
``/`` and ``GET /api/lookup`` which answers by sending a *real* DNS query to
this process's own DNS socket, so the JSON shown in /docs is the actual wire
response the forwarder produces.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import random
import re
import threading
import time
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional, Tuple

import uvicorn
from dnslib import QTYPE, RR, TXT, DNSRecord
from dnslib.server import BaseResolver, DNSLogger, DNSServer
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

log = logging.getLogger("forwarder")

NAME_RE = re.compile(r"^[a-z0-9_]([a-z0-9_.-]*[a-z0-9_])?$")

RCODE_NAMES = {0: "NOERROR", 1: "FORMERR", 2: "SERVFAIL", 3: "NXDOMAIN", 4: "NOTIMP", 5: "REFUSED"}


def normalize_name(name: str) -> str:
    """Lower-case, strip the trailing dot; reject obviously bad names."""
    n = name.strip().lower().rstrip(".")
    if not n or not NAME_RE.match(n) or ".." in n:
        raise ValueError(f"invalid DNS name: {name!r}")
    return n


def txt_value_from_rr(rr: RR) -> str:
    """Concatenate the (possibly chunked) TXT character-strings of an RR."""
    return b"".join(bytes(chunk) for chunk in rr.rdata.data).decode("utf-8", "replace")


def txt_chunks(value: str) -> List[bytes]:
    """Split a TXT value into <=255-byte chunks (mirrors dns_node)."""
    raw = value.encode("utf-8")
    if not raw:
        return [b""]
    return [raw[i : i + 255] for i in range(0, len(raw), 255)]


# --------------------------------------------------------------------------
# Data model
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Upstream:
    id: str
    host: str
    port: int

    @property
    def dns(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass
class UpstreamResult:
    node_id: str
    ok: bool                       # got a response with RCODE == NOERROR
    rcode: Optional[int]
    records: List["StoredTxtRR"] = field(default_factory=list)
    error: Optional[str] = None
    latency_ms: float = 0.0
    at: float = field(default_factory=time.monotonic)


@dataclass
class StoredTxtRR:
    """One TXT RR as received: chunked rdata plus the upstream TTL."""
    chunks: List[bytes]
    ttl: int

    def logical_value(self) -> str:
        return b"".join(self.chunks).decode("utf-8", "replace")


@dataclass
class AdoptedAnswer:
    """The newest answer adopted for a name, with its ordering token."""
    seq: int
    at: float                      # monotonic adoption timestamp
    source: str                    # upstream id that supplied it
    records: List[StoredTxtRR]     # empty => authoritative NOERROR with no TXT
    orig_ttl: float                # cache lifetime used for countdown

    @property
    def is_empty(self) -> bool:
        return not self.records

    @property
    def values(self) -> List[str]:
        return [r.logical_value() for r in self.records]

    def lifetime(self, empty_ttl: float) -> float:
        if self.records:
            return float(min(r.ttl for r in self.records))
        return float(empty_ttl)


@dataclass
class WireRecord:
    chunks: List[bytes]
    ttl: int                       # TTL to put on the wire right now


@dataclass
class LookupResult:
    name: str
    rcode: int                     # DNS RCODE to return to the client
    records: List[WireRecord]
    served_from: str               # cache | upstream | stale-grace | servfail
    state: str                     # fresh | fresh-empty | expired | grace | grace-exhausted | cold
    seq: Optional[int] = None
    source: Optional[str] = None
    age: Optional[float] = None
    orig_ttl: Optional[float] = None
    remaining_ttl: Optional[float] = None
    is_empty: bool = False
    values: List[str] = field(default_factory=list)
    error: Optional[str] = None
    token: Optional[int] = None

    def cache_view(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "state": self.state,
            "served_from": self.served_from,
            "rcode": self.rcode,
            "seq": self.seq,
            "source": self.source,
            "is_empty": self.is_empty,
            "values": self.values,
            "age_seconds": round(self.age, 3) if self.age is not None else None,
            "orig_ttl": self.orig_ttl,
            "remaining_ttl": round(self.remaining_ttl, 3) if self.remaining_ttl is not None else None,
            "error": self.error,
        }


@dataclass
class RefreshOutcome:
    name: str
    token: int
    ok: bool
    adopted: bool
    answer: Optional[AdoptedAnswer]
    nodes: List[UpstreamResult]
    error: Optional[str] = None
    elapsed_ms: float = 0.0

    def view(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "token": self.token,
            "ok": self.ok,
            "adopted": self.adopted,
            "error": self.error,
            "elapsed_ms": round(self.elapsed_ms, 1),
            "adopted_answer": (
                {
                    "seq": self.answer.seq,
                    "source": self.answer.source,
                    "is_empty": self.answer.is_empty,
                    "values": self.answer.values,
                    "orig_ttl": self.answer.orig_ttl,
                }
                if self.answer is not None
                else None
            ),
            "upstreams": [
                {
                    "node": r.node_id,
                    "ok": r.ok,
                    "rcode": r.rcode,
                    "values": [x.logical_value() for x in r.records],
                    "error": r.error,
                    "latency_ms": round(r.latency_ms, 1),
                }
                for r in self.nodes
            ],
        }


class CacheEntry:
    """Per-name state: ordering token counter, latest adopted answer, events."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.lock = threading.RLock()
        self.seq_counter = 0
        self.current: Optional[AdoptedAnswer] = None
        self.last_error: Optional[str] = None
        self.last_refresh_at: Optional[float] = None
        self.events: Deque[Dict[str, Any]] = deque(maxlen=80)

    def alloc_token(self) -> int:
        with self.lock:
            self.seq_counter += 1
            return self.seq_counter

    def adopt(self, token: int, answer: AdoptedAnswer) -> bool:
        """Adopt ``answer`` unless a newer token was already adopted."""
        with self.lock:
            if self.current is not None and token < self.current.seq:
                return False
            self.current = answer
            return True

    def event(self, kind: str, **payload: Any) -> None:
        with self.lock:
            self.events.append({"at": round(time.monotonic(), 3), "kind": kind, **payload})

    def view(self, empty_ttl: float, now: Optional[float] = None) -> Dict[str, Any]:
        now = time.monotonic() if now is None else now
        with self.lock:
            cur = self.current
            if cur is None:
                return {
                    "name": self.name,
                    "state": "cold",
                    "seq": None,
                    "source": None,
                    "is_empty": False,
                    "values": [],
                    "age_seconds": None,
                    "orig_ttl": None,
                    "remaining_ttl": None,
                    "last_error": self.last_error,
                    "events": list(self.events)[-20:],
                }
            age = now - cur.at
            lifetime = cur.lifetime(empty_ttl)
            remaining = max(0.0, lifetime - age)
            if age < lifetime:
                state = "fresh-empty" if cur.is_empty else "fresh"
            elif cur.is_empty:
                state = "expired-empty"
            else:
                state = "expired"
            return {
                "name": self.name,
                "state": state,
                "seq": cur.seq,
                "source": cur.source,
                "is_empty": cur.is_empty,
                "values": cur.values,
                "age_seconds": round(age, 3),
                "orig_ttl": cur.orig_ttl,
                "remaining_ttl": round(remaining, 3),
                "last_error": self.last_error,
                "events": list(self.events)[-20:],
            }


class TxtCache:
    def __init__(self) -> None:
        self._entries: Dict[str, CacheEntry] = {}
        self._dict_lock = threading.Lock()

    def get(self, name: str) -> CacheEntry:
        with self._dict_lock:
            entry = self._entries.get(name)
            if entry is None:
                entry = CacheEntry(name)
                self._entries[name] = entry
            return entry

    def names(self) -> List[str]:
        with self._dict_lock:
            return sorted(self._entries)

    def snapshot(self, empty_ttl: float) -> List[Dict[str, Any]]:
        with self._dict_lock:
            entries = list(self._entries.values())
        return [e.view(empty_ttl) for e in entries]

    def clear(self) -> None:
        with self._dict_lock:
            self._entries.clear()


# --------------------------------------------------------------------------
# Forwarder
# --------------------------------------------------------------------------
class Forwarder:
    def __init__(
        self,
        upstreams: List[Upstream],
        grace_period: float = 15.0,
        upstream_timeout: float = 1.5,
        empty_ttl: float = 10.0,
        dns_host: str = "0.0.0.0",
        dns_port: int = 53,
        pool_workers: int = 16,
    ) -> None:
        if len(upstreams) < 1:
            raise ValueError("at least one upstream is required")
        self.upstreams = list(upstreams)
        self._cfg_lock = threading.RLock()
        self.grace_period = float(grace_period)
        self.upstream_timeout = float(upstream_timeout)
        self.empty_ttl = float(empty_ttl)
        self.dns_host = dns_host
        self.dns_port = dns_port

        self.cache = TxtCache()
        self._pool = ThreadPoolExecutor(
            max_workers=pool_workers, thread_name_prefix="txt-fwd-up"
        )
        # Latest probe outcome per upstream id, for /health and the dashboard.
        self.upstream_status: Dict[str, Dict[str, Any]] = {
            u.id: {"id": u.id, "dns": u.dns, "queries": 0, "last_ok": None,
                   "last_rcode": None, "last_error": None, "last_latency_ms": None,
                   "last_at": None}
            for u in self.upstreams
        }
        self._status_lock = threading.Lock()
        # qid -> LookupResult for API self-queries; bounded so it cannot grow.
        self._diag: "OrderedDict[int, LookupResult]" = OrderedDict()
        self._diag_lock = threading.Lock()

    # -- configuration -----------------------------------------------------
    def config(self) -> Dict[str, Any]:
        with self._cfg_lock:
            return {
                "grace_period": self.grace_period,
                "upstream_timeout": self.upstream_timeout,
                "empty_ttl": self.empty_ttl,
            }

    def update_config(
        self,
        grace_period: Optional[float] = None,
        upstream_timeout: Optional[float] = None,
        empty_ttl: Optional[float] = None,
    ) -> Dict[str, Any]:
        with self._cfg_lock:
            if grace_period is not None:
                if not (0.0 <= grace_period <= 3600.0):
                    raise ValueError("grace_period must be within [0, 3600] seconds")
                self.grace_period = float(grace_period)
            if upstream_timeout is not None:
                if not (0.1 <= upstream_timeout <= 30.0):
                    raise ValueError("upstream_timeout must be within [0.1, 30] seconds")
                self.upstream_timeout = float(upstream_timeout)
            if empty_ttl is not None:
                if not (0.0 <= empty_ttl <= 3600.0):
                    raise ValueError("empty_ttl must be within [0, 3600] seconds")
                self.empty_ttl = float(empty_ttl)
            return self.config()

    @property
    def self_query_host(self) -> str:
        return "127.0.0.1" if self.dns_host in ("0.0.0.0", "", "::") else self.dns_host

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    # -- diagnostics for the HTTP lookup -----------------------------------
    def record_diag(self, qid: int, result: LookupResult) -> None:
        with self._diag_lock:
            self._diag[qid] = result
            while len(self._diag) > 512:
                self._diag.popitem(last=False)

    def pop_diag(self, qid: int) -> Optional[LookupResult]:
        with self._diag_lock:
            return self._diag.pop(qid, None)

    # -- upstream DNS I/O --------------------------------------------------
    def query_upstream(self, upstream: Upstream, name: str) -> UpstreamResult:
        """Send one TXT query to one authoritative node (UDP, TCP on TC)."""
        timeout = self.upstream_timeout
        qname = name if name.endswith(".") else name + "."
        q = DNSRecord.question(qname, "TXT")
        q.header.id = random.randint(1, 65535)
        started = time.monotonic()
        try:
            raw = q.send(upstream.host, upstream.port, timeout=timeout)
            reply = DNSRecord.parse(raw)
            if reply.header.tc:
                # Oversized UDP answer: the authoritative node signals TC and
                # the full set must be fetched over TCP (same as the planner).
                raw = q.send(upstream.host, upstream.port, tcp=True, timeout=timeout)
                reply = DNSRecord.parse(raw)
            rcode = int(reply.header.rcode)
            records: List[StoredTxtRR] = []
            for rr in reply.rr:
                if rr.rtype == QTYPE.TXT:
                    records.append(
                        StoredTxtRR(chunks=[bytes(c) for c in rr.rdata.data], ttl=int(rr.ttl))
                    )
            latency = (time.monotonic() - started) * 1000.0
            result = UpstreamResult(
                node_id=upstream.id,
                ok=(rcode == 0),
                rcode=rcode,
                records=records,
                error=None if rcode == 0 else f"upstream rcode {RCODE_NAMES.get(rcode, rcode)}",
                latency_ms=latency,
            )
        except Exception as exc:  # unreachable / timeout / parse error
            latency = (time.monotonic() - started) * 1000.0
            result = UpstreamResult(
                node_id=upstream.id,
                ok=False,
                rcode=None,
                error=f"{type(exc).__name__}: {exc}",
                latency_ms=latency,
            )
        self._record_upstream_status(result)
        return result

    def _record_upstream_status(self, result: UpstreamResult) -> None:
        with self._status_lock:
            st = self.upstream_status.setdefault(
                result.node_id,
                {"id": result.node_id, "dns": "", "queries": 0, "last_ok": None,
                 "last_rcode": None, "last_error": None, "last_latency_ms": None,
                 "last_at": None},
            )
            st["queries"] += 1
            st["last_ok"] = result.ok
            st["last_rcode"] = result.rcode
            st["last_error"] = result.error
            st["last_latency_ms"] = round(result.latency_ms, 1)
            st["last_at"] = time.time()

    def upstream_status_view(self) -> List[Dict[str, Any]]:
        with self._status_lock:
            return [dict(v) for v in self.upstream_status.values()]

    def _fanout(self, name: str) -> Tuple[Optional[UpstreamResult], List[UpstreamResult]]:
        """Query both upstreams concurrently; return the first NOERROR result.

        We do not wait for the slower node once a NOERROR is in hand: the
        requirement is that *any* node answering NOERROR supplies the answer.
        Every query still runs in the pool and updates upstream status.
        """
        futs = {
            self._pool.submit(self.query_upstream, u, name): u
            for u in self.upstreams
        }
        collected: List[UpstreamResult] = []
        first_noerror: Optional[UpstreamResult] = None
        try:
            for fut in as_completed(futs, timeout=self.upstream_timeout + 2.0):
                upstream = futs[fut]
                try:
                    res = fut.result()
                except Exception as exc:  # defensive: query_upstream never raises
                    res = UpstreamResult(
                        node_id=upstream.id, ok=False, rcode=None,
                        error=f"{type(exc).__name__}: {exc}",
                    )
                collected.append(res)
                if res.ok and first_noerror is None:
                    first_noerror = res
                    break
        except TimeoutError:
            log.warning("fanout for %s timed out waiting for upstreams", name)
        return first_noerror, collected

    # -- refresh with ordering tokens -------------------------------------
    def refresh(self, name: str, reason: str = "query") -> RefreshOutcome:
        """Start a fresh origin round for ``name`` and apply its result.

        The token is allocated *before* any upstream I/O, so two overlapping
        rounds are ordered by initiation time and the adoption guard in
        ``CacheEntry.adopt`` enforces the late-old-vs-newer rule.
        """
        key = normalize_name(name)
        entry = self.cache.get(key)
        token = entry.alloc_token()
        started = time.monotonic()
        entry.event("refresh_start", seq=token, reason=reason)
        log.info("forwarder refresh name=%s seq=%s reason=%s", key, token, reason)

        winner, nodes = self._fanout(key)
        elapsed = (time.monotonic() - started) * 1000.0

        if winner is not None:
            answer = AdoptedAnswer(
                seq=token,
                at=time.monotonic(),
                source=winner.node_id,
                records=winner.records,
                orig_ttl=(min(r.ttl for r in winner.records) if winner.records else self.empty_ttl),
            )
            adopted = entry.adopt(token, answer)
            if adopted:
                entry.last_error = None
                entry.last_refresh_at = answer.at
                entry.event(
                    "adopt", seq=token, source=answer.source,
                    empty=answer.is_empty, values=answer.values,
                    ttl=answer.orig_ttl, elapsed_ms=round(elapsed, 1),
                )
                log.info(
                    "forwarder adopt name=%s seq=%s source=%s empty=%s values=%r",
                    key, token, answer.source, answer.is_empty, answer.values,
                )
            else:
                newer = entry.current
                entry.event(
                    "discard_stale", seq=token,
                    adopted_seq=newer.seq if newer else None,
                    source=winner.node_id, empty=not winner.records,
                    values=[r.logical_value() for r in winner.records],
                )
                log.info(
                    "forwarder discard late refresh name=%s seq=%s < adopted=%s",
                    key, token, newer.seq if newer else None,
                )
            return RefreshOutcome(
                name=key, token=token, ok=True, adopted=adopted,
                answer=entry.current if not adopted else answer,
                nodes=nodes, elapsed_ms=elapsed,
            )

        errors = [f"{r.node_id}: {r.error}" for r in nodes if not r.ok]
        err = "; ".join(errors) or "no upstream responded"
        entry.last_error = err
        entry.last_refresh_at = time.monotonic()
        entry.event("refresh_failed", seq=token, errors=errors, elapsed_ms=round(elapsed, 1))
        log.warning("forwarder refresh failed name=%s seq=%s: %s", key, token, err)
        return RefreshOutcome(
            name=key, token=token, ok=False, adopted=False,
            answer=entry.current, nodes=nodes, error=err, elapsed_ms=elapsed,
        )

    # -- the lookup state machine used by the DNS resolver -----------------
    def lookup(self, name: str, qid: Optional[int] = None, force: bool = False) -> LookupResult:
        key = normalize_name(name)
        entry = self.cache.get(key)

        if not force:
            with entry.lock:
                cur = entry.current
                if cur is not None:
                    age = time.monotonic() - cur.at
                    if age < cur.lifetime(self.empty_ttl):
                        result = self._wire_for(key, cur, age, served_from="cache")
                        self._remember(qid, result)
                        return result

        # Cold / expired / forced: go to origin.  This blocks the requesting
        # DNS handler thread only; dnslib threads other requests separately.
        rfr = self.refresh(key, reason="force" if force else "expiry")

        with entry.lock:
            cur = entry.current
            now = time.monotonic()
            if cur is not None:
                age = now - cur.at
                lifetime = cur.lifetime(self.empty_ttl)
                if age < lifetime:
                    # Fresh after the round (our adoption or a concurrent newer
                    # round that won the ordering race).
                    served = "upstream" if rfr.ok and rfr.adopted and cur.seq == rfr.token else "cache"
                    result = self._wire_for(key, cur, age, served_from=served)
                    result.token = rfr.token
                    self._remember(qid, result)
                    return result

                # Expired again (or the adopted answer is itself past TTL).
                grace_end = cur.orig_ttl + self.grace_period
                if not cur.is_empty and age <= grace_end:
                    # Both-origin-failed path is the only way to land here with
                    # an expired non-empty entry: return the old value at TTL 0
                    # inside the configurable grace window.
                    result = LookupResult(
                        name=key, rcode=0,
                        records=[WireRecord(chunks=r.chunks, ttl=0) for r in cur.records],
                        served_from="stale-grace", state="grace",
                        seq=cur.seq, source=cur.source, age=age,
                        orig_ttl=cur.orig_ttl, remaining_ttl=0.0,
                        is_empty=False, values=cur.values,
                        error=rfr.error if not rfr.ok else None, token=rfr.token,
                    )
                    self._remember(qid, result)
                    return result

                if cur.is_empty:
                    state = "expired-empty"
                else:
                    state = "grace-exhausted"
                result = LookupResult(
                    name=key, rcode=2, records=[],
                    served_from="servfail", state=state,
                    seq=cur.seq, source=cur.source, age=age,
                    orig_ttl=cur.orig_ttl, remaining_ttl=0.0,
                    is_empty=cur.is_empty, values=cur.values if cur.is_empty else [],
                    error=rfr.error or entry.last_error, token=rfr.token,
                )
                self._remember(qid, result)
                return result

        # No adopted answer at all and origin failed.
        result = LookupResult(
            name=key, rcode=2, records=[], served_from="servfail", state="cold",
            error=rfr.error or entry.last_error, token=rfr.token,
        )
        self._remember(qid, result)
        return result

    def _remember(self, qid: Optional[int], result: LookupResult) -> None:
        if qid is not None:
            self.record_diag(qid, result)

    def _wire_for(self, key: str, cur: AdoptedAnswer, age: float, served_from: str) -> LookupResult:
        lifetime = cur.lifetime(self.empty_ttl)
        remaining = max(0.0, lifetime - age)
        # Ceiling keeps a positive wire TTL for the whole fresh interval and
        # makes the countdown read 3 -> 2 -> 1 on short samples.
        records = [
            WireRecord(chunks=r.chunks, ttl=max(0, int(math.ceil(r.ttl - age))))
            for r in cur.records
        ]
        return LookupResult(
            name=key, rcode=0, records=records,
            served_from=served_from,
            state="fresh-empty" if cur.is_empty else "fresh",
            seq=cur.seq, source=cur.source, age=age,
            orig_ttl=cur.orig_ttl, remaining_ttl=remaining,
            is_empty=cur.is_empty, values=cur.values,
        )

    def entry_view(self, name: str) -> Dict[str, Any]:
        return self.cache.get(normalize_name(name)).view(self.empty_ttl)


# --------------------------------------------------------------------------
# DNS data plane
# --------------------------------------------------------------------------
class ForwardResolver(BaseResolver):
    """dnslib resolver: TXT goes through the cache state machine; other
    qtypes are relayed verbatim to the two authoritative nodes."""

    def __init__(self, forwarder: Forwarder) -> None:
        self.forwarder = forwarder

    def resolve(self, request, handler):
        qtype = request.q.qtype
        if qtype == QTYPE.TXT:
            return self._resolve_txt(request, handler)
        return self._relay_other(request, handler)

    def _resolve_txt(self, request, handler):
        qname = str(request.q.qname)
        try:
            outcome = self.forwarder.lookup(qname, qid=request.header.id)
        except Exception:  # never let the handler thread die silently
            log.exception("forwarder lookup failed for %s", qname)
            reply = request.reply()
            reply.header.rcode = 2
            return reply

        reply = request.reply()
        reply.header.qr = 1
        reply.header.aa = 0          # we are a forwarder, not authoritative
        reply.header.ra = 1         # recursion available to clients
        reply.header.rcode = outcome.rcode

        if outcome.rcode == 0:
            for wire in outcome.records:
                reply.add_answer(
                    RR(request.q.qname, QTYPE.TXT, rdata=TXT(wire.chunks), ttl=wire.ttl)
                )

        # Same oversized-UDP protection as the authoritative nodes: signal TC
        # and let the client retry over TCP for the full record set.
        if getattr(handler, "protocol", "udp") == "udp" and len(reply.pack()) > 512:
            truncated = request.reply()
            truncated.header.qr = 1
            truncated.header.aa = 0
            truncated.header.ra = 1
            truncated.header.tc = 1
            truncated.header.rcode = outcome.rcode
            return truncated
        return reply

    def _relay_other(self, request, handler):
        """Forward non-TXT queries to the upstreams, uncached, in order."""
        use_tcp = getattr(handler, "protocol", "udp") == "tcp"
        last_error: Optional[str] = None
        for upstream in self.forwarder.upstreams:
            try:
                raw = request.send(
                    upstream.host, upstream.port, tcp=use_tcp,
                    timeout=self.forwarder.upstream_timeout,
                )
                return DNSRecord.parse(raw)
            except Exception as exc:
                last_error = f"{upstream.id}: {type(exc).__name__}: {exc}"
                continue
        log.warning("non-TXT relay failed for %s: %s", request.q.qname, last_error)
        reply = request.reply()
        reply.header.rcode = 2
        return reply


# --------------------------------------------------------------------------
# HTTP control / observation plane
# --------------------------------------------------------------------------
class ConfigIn(BaseModel):
    grace_period: Optional[float] = Field(default=None, ge=0, le=3600)
    upstream_timeout: Optional[float] = Field(default=None, ge=0.1, le=30)
    empty_ttl: Optional[float] = Field(default=None, ge=0, le=3600)


class RefreshIn(BaseModel):
    name: str = Field(min_length=1, max_length=255)


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>本地 TXT 转发器</title>
<style>
  :root { color-scheme: light dark; }
  body { font-family: ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
         margin: 0; background: #f6f7f9; color: #1f2328; }
  header { background: #0f172a; color: #e2e8f0; padding: 18px 28px; }
  header h1 { margin: 0 0 4px; font-size: 20px; }
  header p { margin: 0; font-size: 13px; color: #94a3b8; }
  main { max-width: 1080px; margin: 24px auto; padding: 0 20px; }
  .card { background: #fff; border: 1px solid #d8dee4; border-radius: 10px;
          padding: 18px 20px; margin-bottom: 18px; box-shadow: 0 1px 2px rgba(0,0,0,.04); }
  .row { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }
  input[type=text] { flex: 1; min-width: 280px; padding: 10px 12px; font-size: 14px;
          border: 1px solid #c4ccd4; border-radius: 8px; }
  button { padding: 10px 18px; font-size: 14px; border: 0; border-radius: 8px;
           background: #2563eb; color: #fff; cursor: pointer; }
  button.secondary { background: #475569; }
  button:hover { opacity: .92; }
  label.chk { font-size: 13px; color: #475569; display: flex; align-items: center; gap: 6px; }
  pre { background: #0b1020; color: #d7e3f4; padding: 14px; border-radius: 8px;
        overflow:auto; font-size: 12.5px; line-height: 1.5; max-height: 520px; }
  table { border-collapse: collapse; width: 100%; font-size: 13px; }
  th, td { text-align: left; padding: 7px 9px; border-bottom: 1px solid #e6e9ee; vertical-align: top; }
  th { color: #57606a; font-weight: 600; }
  .tag { display: inline-block; padding: 1px 8px; border-radius: 999px; font-size: 12px; font-weight: 600; }
  .fresh { background: #dcfce7; color: #166534; }
  .cache { background: #dbeafe; color: #1e40af; }
  .grace { background: #fef9c3; color: #854d0e; }
  .servfail { background: #fee2e2; color: #991b1b; }
  .empty { background: #e9d5ff; color: #6b21a8; }
  .muted { color: #6b7280; font-size: 12.5px; }
  a { color: #2563eb; }
  code { background: #eef2f7; padding: 1px 5px; border-radius: 4px; }
</style>
</head>
<body>
<header>
  <h1>本地 TXT 转发器 · 仅转发到两台权威 DNS（ns1 / ns2）</h1>
  <p>缓存有效时直接应答且 TTL 递减；双节点失败时宽限期内返回 TTL 0 旧值，否则 SERVFAIL。
     完整接口文档：<a href="/docs" style="color:#93c5fd">/docs</a>（在 <code>/api/lookup</code> 里输入域名即可看到真实 DNS 应答）</p>
</header>
<main>
  <section class="card">
    <div class="row">
      <input id="name" type="text" placeholder="_acme-challenge.short.example.com"
             value="_acme-challenge.short.example.com">
      <label class="chk"><input id="refresh" type="checkbox"> 强制回源后再查</label>
      <button onclick="lookup()">查询真实 DNS 应答</button>
      <button class="secondary" onclick="refreshCache()">刷新缓存表</button>
    </div>
    <p class="muted" style="margin-bottom:0">也可以直接用 DNS 客户端：
      <code>dig @127.0.0.1 -p 5353 TXT _acme-challenge.short.example.com +noall +answer +ttlid</code></p>
  </section>

  <section class="card" id="resultCard" style="display:none">
    <h3 style="margin-top:0">实际 DNS 应答（经本机 DNS socket 往返）</h3>
    <pre id="result">查询中…</pre>
  </section>

  <section class="card">
    <h3 style="margin-top:0">缓存与上游状态 <button class="secondary" style="padding:4px 10px;font-size:12px"
       onclick="loadCache()">刷新</button></h3>
    <div id="cacheTable">加载中…</div>
    <h3>上游探测</h3>
    <div id="upTable"></div>
    <h3>运行配置（宽限期 / 超时 / 空答案缓存 TTL）</h3>
    <div class="row">
      <label class="chk">grace_period(s) <input id="cfgGrace" type="number" min="0" max="3600" style="width:90px"></label>
      <label class="chk">upstream_timeout(s) <input id="cfgTimeout" type="number" step="0.1" min="0.1" max="30" style="width:90px"></label>
      <label class="chk">empty_ttl(s) <input id="cfgEmpty" type="number" min="0" max="3600" style="width:90px"></label>
      <button onclick="saveConfig()">保存配置</button>
      <span id="cfgMsg" class="muted"></span>
    </div>
  </section>
</main>
<script>
function esc(s){ return String(s??"").replace(/[&<>"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c])); }
function tagFor(state, served){
  if (served === "servfail" || state === "grace-exhausted") return '<span class="tag servfail">SERVFAIL</span>';
  if (served === "stale-grace" || state === "grace") return '<span class="tag grace">宽限旧值 TTL0</span>';
  if (state === "fresh-empty" || state === "expired-empty") return '<span class="tag empty">空答复</span>';
  if (served === "upstream") return '<span class="tag fresh">刚回源</span>';
  return '<span class="tag cache">缓存</span>';
}
async function lookup(){
  const name = document.getElementById('name').value.trim();
  const force = document.getElementById('refresh').checked;
  document.getElementById('resultCard').style.display = '';
  document.getElementById('result').textContent = '查询中…';
  try {
    const r = await fetch(`/api/lookup?name=${encodeURIComponent(name)}&refresh=${force}`);
    const data = await r.json();
    document.getElementById('result').textContent = JSON.stringify(data, null, 2);
    loadCache();
  } catch(e) { document.getElementById('result').textContent = '请求失败: ' + e; }
}
async function loadCache(){
  const [c, h] = await Promise.all([fetch('/api/cache').then(r=>r.json()), fetch('/health').then(r=>r.json())]);
  document.getElementById('cfgGrace').value = h.config.grace_period;
  document.getElementById('cfgTimeout').value = h.config.upstream_timeout;
  document.getElementById('cfgEmpty').value = h.config.empty_ttl;
  if (!c.entries.length){ document.getElementById('cacheTable').innerHTML = '<span class="muted">暂无缓存条目</span>'; }
  else {
    let rows = c.entries.map(e => `<tr>
      <td><code>${esc(e.name)}</code><br>${tagFor(e.state, e.served_from ?? (e.state.startsWith('fresh')?'cache':''))}</td>
      <td>${e.is_empty ? '<span class="muted">NOERROR 空（已清旧值）</span>' : esc((e.values||[]).join(' , '))}</td>
      <td>seq=${e.seq ?? '-'}<br>来源=${esc(e.source ?? '-')}</td>
      <td>age=${e.age_seconds ?? '-'}s<br>原TTL=${e.orig_ttl ?? '-'}<br>剩余≈${e.remaining_ttl ?? '-'}s</td>
      <td>${e.last_error ? esc(e.last_error) : ''}</td>
    </tr>`).join('');
    document.getElementById('cacheTable').innerHTML =
      `<table><thead><tr><th>域名 / 状态</th><th>采纳的 TXT</th><th>版本</th><th>TTL 计时</th><th>最后错误</th></tr></thead><tbody>${rows}</tbody></table>`;
  }
  document.getElementById('upTable').innerHTML = `<table><thead><tr><th>上游</th><th>地址</th><th>查询数</th><th>最近结果</th><th>延迟</th><th>错误</th></tr></thead><tbody>` +
    h.upstreams.map(u => `<tr><td>${esc(u.id)}</td><td><code>${esc(u.dns)}</code></td><td>${u.queries}</td>
      <td>${u.last_ok===null?'<span class="muted">未查询</span>':(u.last_ok?'<span class="tag fresh">NOERROR</span>':'<span class="tag servfail">失败</span>')}
      ${u.last_rcode!==null?(' rcode='+u.last_rcode):''}</td>
      <td>${u.last_latency_ms??'-'} ms</td><td>${esc(u.last_error||'')}</td></tr>`).join('') + `</tbody></table>`;
}
async function saveConfig(){
  const body = { grace_period: parseFloat(document.getElementById('cfgGrace').value),
                 upstream_timeout: parseFloat(document.getElementById('cfgTimeout').value),
                 empty_ttl: parseFloat(document.getElementById('cfgEmpty').value) };
  const r = await fetch('/admin/config', {method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
  const d = await r.json();
  document.getElementById('cfgMsg').textContent = r.ok ? ('已保存: ' + JSON.stringify(d.config)) : ('保存失败: ' + JSON.stringify(d));
  loadCache();
}
function refreshCache(){ loadCache(); }
document.getElementById('name').addEventListener('keydown', e => { if (e.key === 'Enter') lookup(); });
loadCache();
setInterval(loadCache, 2000);
</script>
</body>
</html>
"""


def build_app(forwarder: Forwarder) -> FastAPI:
    app = FastAPI(
        title="acme-txt-forwarder",
        version="1.0.0",
        description=(
            "本地 TXT 缓存转发器：只查询两台现有权威 DNS。"
            "缓存内 TTL 递减；回源时任一节点 NOERROR 即采纳（空答复清旧缓存）；"
            "双节点失败在宽限期内返回 TTL 0 旧值，否则 SERVFAIL；"
            "同名刷新按发起序号防迟到覆盖。"
        ),
    )

    @app.get("/health")
    def health():
        return {
            "ok": True,
            "service": "txt-forwarder",
            "dns_listen": f"{forwarder.dns_host}:{forwarder.dns_port}",
            "config": forwarder.config(),
            "upstreams": forwarder.upstream_status_view(),
            "cache_names": forwarder.cache.names(),
        }

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def dashboard():
        return DASHBOARD_HTML

    @app.get("/api/lookup", summary="向转发器的真实 DNS 端口发一次 TXT 查询并返回完整应答")
    def api_lookup(
        name: str = Query(..., min_length=1, max_length=255,
                          description="要查询的域名，例如 _acme-challenge.short.example.com"),
        refresh: bool = Query(False, description="先强制回源刷新一次，再走真实 DNS 查询"),
    ):
        try:
            key = normalize_name(name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

        forced = None
        if refresh:
            forced = forwarder.refresh(key, reason="api-force").view()

        qid = random.randint(1, 65535)
        q = DNSRecord.question(key + ".", "TXT")
        q.header.id = qid
        try:
            raw = q.send(
                forwarder.self_query_host, forwarder.dns_port,
                timeout=max(4.0, forwarder.upstream_timeout + 3.0),
            )
            reply = DNSRecord.parse(raw)
            if reply.header.tc:
                raw = q.send(
                    forwarder.self_query_host, forwarder.dns_port, tcp=True,
                    timeout=max(4.0, forwarder.upstream_timeout + 3.0),
                )
                reply = DNSRecord.parse(raw)
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"forwarder DNS plane unreachable: {type(exc).__name__}: {exc}")

        answers = []
        for rr in reply.rr:
            if rr.rtype == QTYPE.TXT:
                chunks = [bytes(c) for c in rr.rdata.data]
                answers.append({
                    "name": str(rr.rname),
                    "type": "TXT",
                    "ttl": rr.ttl,
                    "txt": [b"".join(chunks).decode("utf-8", "replace")],
                    "chunks": [c.decode("utf-8", "replace") for c in chunks],
                })
        h = reply.header
        diag = forwarder.pop_diag(qid)
        return {
            "name": key,
            "query": {"qid": qid, "qname": key + ".", "qtype": "TXT"},
            "dns": {
                "id": h.id,
                "rcode": int(h.rcode),
                "rcode_name": RCODE_NAMES.get(int(h.rcode), str(h.rcode)),
                "flags": {"qr": int(h.qr), "aa": int(h.aa), "tc": int(h.tc),
                          "rd": int(h.rd), "ra": int(h.ra), "ad": int(h.ad), "cd": int(h.cd)},
                "answers": answers,
            },
            "cache": diag.cache_view() if diag is not None else forwarder.entry_view(key),
            "forced_refresh": forced,
            "upstreams": forwarder.upstream_status_view(),
        }

    @app.get("/api/cache", summary="查看所有域名的缓存条目、TTL 计时与事件")
    def api_cache():
        return {"config": forwarder.config(), "entries": forwarder.cache.snapshot(forwarder.empty_ttl)}

    @app.post("/admin/refresh", summary="强制对一个域名发起一轮回源刷新（用于交错测试/演示）")
    def admin_refresh(body: RefreshIn):
        try:
            key = normalize_name(body.name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        outcome = forwarder.refresh(key, reason="admin")
        return {"refresh": outcome.view(), "cache": forwarder.entry_view(key)}

    @app.get("/admin/config", summary="读取运行配置")
    def admin_config_get():
        return {"config": forwarder.config()}

    @app.post("/admin/config", summary="运行时调整宽限期/上游超时/空答案 TTL")
    def admin_config_set(body: ConfigIn):
        try:
            cfg = forwarder.update_config(
                grace_period=body.grace_period,
                upstream_timeout=body.upstream_timeout,
                empty_ttl=body.empty_ttl,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        return {"config": cfg}

    @app.post("/admin/reset", summary="清空转发器缓存与诊断（不影响两台权威节点）")
    def admin_reset():
        forwarder.cache.clear()
        with forwarder._diag_lock:
            forwarder._diag.clear()
        return {"ok": True, "cache_names": forwarder.cache.names()}

    return app


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------
def _upstream_from_env(idx: int, default_dns: str) -> Upstream:
    node_id = os.environ.get(f"UPSTREAM{idx}_ID", f"ns{idx}")
    dns = os.environ.get(f"UPSTREAM{idx}_DNS", default_dns)
    host, _, port = dns.partition(":")
    return Upstream(id=node_id, host=host or "127.0.0.1", port=int(port or "53"))


def build_forwarder_from_env() -> Forwarder:
    return Forwarder(
        upstreams=[
            _upstream_from_env(1, "127.0.0.1:5301"),
            _upstream_from_env(2, "127.0.0.1:5302"),
        ],
        grace_period=float(os.environ.get("GRACE_PERIOD", "15")),
        upstream_timeout=float(os.environ.get("UPSTREAM_TIMEOUT", "1.5")),
        empty_ttl=float(os.environ.get("EMPTY_TTL", "10")),
        dns_host=os.environ.get("FORWARDER_DNS_HOST", "0.0.0.0"),
        dns_port=int(os.environ.get("FORWARDER_DNS_PORT", "53")),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Local TXT caching forwarder")
    parser.add_argument("--dns-host", default=os.environ.get("FORWARDER_DNS_HOST", "0.0.0.0"))
    parser.add_argument("--dns-port", type=int, default=int(os.environ.get("FORWARDER_DNS_PORT", "53")))
    parser.add_argument("--api-host", default=os.environ.get("FORWARDER_API_HOST", "0.0.0.0"))
    parser.add_argument("--api-port", type=int, default=int(os.environ.get("FORWARDER_API_PORT", "8080")))
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s forwarder %(levelname)s %(message)s",
    )

    forwarder = build_forwarder_from_env()
    forwarder.dns_host = args.dns_host
    forwarder.dns_port = args.dns_port

    resolver = ForwardResolver(forwarder)
    quiet = DNSLogger(log="-request,-reply,-truncated,-error")
    dns_servers = [
        DNSServer(resolver, address=args.dns_host, port=args.dns_port, tcp=False, logger=quiet),
        DNSServer(resolver, address=args.dns_host, port=args.dns_port, tcp=True, logger=quiet),
    ]
    for server in dns_servers:
        server.start_thread()

    log.info(
        "forwarder dns=%s:%s api=%s:%s upstreams=%s grace=%ss timeout=%ss empty_ttl=%ss",
        args.dns_host, args.dns_port, args.api_host, args.api_port,
        [u.dns for u in forwarder.upstreams],
        forwarder.grace_period, forwarder.upstream_timeout, forwarder.empty_ttl,
    )
    uvicorn.run(
        build_app(forwarder),
        host=args.api_host,
        port=args.api_port,
        log_level="warning",
    )


if __name__ == "__main__":
    main()
