"""Deterministic benchmark/fault-injection API simulator, served over REST/JSON and gRPC.

REST contract (v1):
  GET  /api/v1/metadata                 dataset identity, snapshot token, capabilities
  GET  /api/v1/records?page&page_size[&snapshot]
                                        page-numbered listing; ``snapshot`` pins the listing and
                                        yields 410 once the dataset snapshot has moved on
  GET  /api/v1/records/{id}             record detail; ``owner.href`` links a shared resource
  GET  /api/v1/resources/{id}           shared linked resource
  Responses are gzip-compressed when the request sends ``Accept-Encoding: gzip``.
  GET  /_sim/stats   POST /_sim/reset   ground-truth counters (not counted themselves)
  POST /_sim/mutate?epoch&change&insert&delete&resource_change   serve a mutated dataset

gRPC (``--grpc-port``): service ingestflux.sim.v1.SyntheticRecords with ListRecords, GetRecord,
GetResource over the same state, faults and counters (schema:
src/ingestflux/adapters/synthetic_wire.proto). The simulator imports only that generated schema
module from the ingestflux package, never engine code.

Both front ends share one protocol-independent core: admission (counting, rate limit, capacity,
latency), the data functions, and an optional shared bandwidth-limited link (``--bandwidth-mbps``)
over which every response body is "transmitted" in turn.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gzip
import hashlib
import json
import math
import random
import socket
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from aiohttp import web

from . import dataset as ds

MAX_PAGE_SIZE = 1000
GRPC_SERVICE = "ingestflux.sim.v1.SyntheticRecords"


@dataclass
class Faults:
    latency_ms: float = 0.0
    latency_jitter_ms: float = 0.0  # + uniform [0, jitter] per request (seeded, reproducible)
    rate_limit_rps: float | None = None  # token bucket; over the limit -> 429 + Retry-After
    rate_limit_burst: int = 10
    # (after_n_requests, new_capacity): capacity changes mid-run (reject_overload mode)
    capacity_change: tuple[int, int] | None = None
    max_concurrency: int | None = None  # bounded server capacity: excess requests queue ...
    reject_overload: bool = False  # ... or, if set, are rejected at once with 503
    overload_retry_after_s: int | None = None  # Retry-After header on overload rejections
    fail_records: dict[str, int] = field(default_factory=dict)  # record id -> HTTP status
    malformed_records: set[str] = field(default_factory=set)  # 200 with an undecodable body
    snapshot_change_after_pages: int | None = None  # snapshot moves after N list responses
    shift_after_page: int | None = None  # pages > N start one item early (offset drift)
    # record id -> (status, n): the first n detail requests fail with status, then succeed
    flaky_records: dict[str, tuple[int, int]] = field(default_factory=dict)
    flaky_retry_after_s: int | None = None  # Retry-After header on flaky failures
    # record id -> (seconds, n): the first n detail requests stall before answering
    stall_records: dict[str, tuple[float, int]] = field(default_factory=dict)
    bandwidth_mbps: float | None = None  # shared link for all response bodies; None = unlimited
    gzip_level: int = 6  # REST compression level when the client accepts gzip


@dataclass
class SimState:
    spec: ds.DatasetSpec
    faults: Faults
    view: ds.View = field(init=False)
    epoch: int = 0
    pages_served: int = 0
    requests: Counter[str] = field(default_factory=Counter)
    wire_bytes: Counter[str] = field(default_factory=Counter)  # response body bytes per route
    inflight: int = 0
    peak_inflight: int = 0
    # Ground truth of the latency actually injected (timer granularity can inflate it).
    delay_count: int = 0
    delay_seconds: float = 0.0
    delay_max: float = 0.0
    rejected: int = 0
    throttled: int = 0
    tokens: float = 0.0
    tokens_at: float = 0.0
    link_free: float = 0.0
    cpu0: float = field(default_factory=time.process_time)
    rng: random.Random = field(default_factory=lambda: random.Random(0))  # noqa: S311
    detail_hits: Counter[str] = field(default_factory=Counter)  # per record id
    sem: asyncio.Semaphore | None = None
    grpc_target: str | None = None  # set when the gRPC front end is serving

    def __post_init__(self) -> None:
        self.view = ds.View(self.spec)
        if self.faults.max_concurrency:
            self.sem = asyncio.Semaphore(self.faults.max_concurrency)

    @property
    def snapshot(self) -> str:
        s = self.spec
        raw = (
            f"{ds.GENERATOR_VERSION}:{s.seed}:{s.records}:{s.resources}:{self.epoch}:{self.view.m}"
        )
        return hashlib.sha256(raw.encode()).hexdigest()[:16]


class SimError(Exception):
    """A protocol-independent failure; front ends render it as HTTP status or gRPC code."""

    def __init__(self, status: int, code: str, retry_after: int | None = None) -> None:
        super().__init__(code)
        self.status, self.code, self.retry_after = status, code, retry_after


class Malformed(Exception):
    """The response must be undecodable (malformed_records fault)."""


# --- core: admission -----------------------------------------------------------------------------


@contextlib.asynccontextmanager
async def admit(st: SimState, route: str) -> AsyncIterator[None]:
    """Count the request, then apply rate limit, capacity and latency. Raises SimError when the
    request is refused before being served (429 / 503)."""
    st.requests[route] += 1
    st.requests["total"] += 1
    f = st.faults
    if f.rate_limit_rps:
        now = time.monotonic()
        if st.tokens_at == 0.0:
            st.tokens, st.tokens_at = float(f.rate_limit_burst), now
        st.tokens = min(f.rate_limit_burst, st.tokens + (now - st.tokens_at) * f.rate_limit_rps)
        st.tokens_at = now
        if st.tokens < 1:
            st.throttled += 1
            raise SimError(
                429, "rate_limited", max(1, math.ceil((1 - st.tokens) / f.rate_limit_rps))
            )
        st.tokens -= 1
    if f.capacity_change and st.requests["total"] == f.capacity_change[0]:
        f.max_concurrency = f.capacity_change[1]
    if f.reject_overload and st.inflight >= (f.max_concurrency or 0):
        st.rejected += 1
        raise SimError(503, "overloaded", f.overload_retry_after_s)
    if st.sem is not None and not f.reject_overload:
        await st.sem.acquire()
    st.inflight += 1
    st.peak_inflight = max(st.peak_inflight, st.inflight)
    try:
        if f.latency_ms or f.latency_jitter_ms:
            t = time.perf_counter()
            jitter = st.rng.uniform(0, f.latency_jitter_ms)
            await asyncio.sleep((f.latency_ms + jitter) / 1000)
            d = time.perf_counter() - t
            st.delay_count += 1
            st.delay_seconds += d
            st.delay_max = max(st.delay_max, d)
        yield
    finally:
        st.inflight -= 1
        if st.sem is not None and not f.reject_overload:
            st.sem.release()


async def transmit(st: SimState, route: str, nbytes: int) -> None:
    """Account a response body and, with a bandwidth limit, hold it until a shared link has
    carried it (bodies queue for the link one after another, like a real bottleneck)."""
    st.wire_bytes[route] += nbytes
    st.wire_bytes["total"] += nbytes
    if st.faults.bandwidth_mbps:
        now = time.monotonic()
        start = max(now, st.link_free)
        st.link_free = start + nbytes * 8 / (st.faults.bandwidth_mbps * 1e6)
        await asyncio.sleep(st.link_free - now)


# --- core: data ----------------------------------------------------------------------------------


def core_list(st: SimState, page: int, size: int, snapshot: str | None) -> dict[str, Any]:
    if not 1 <= size <= MAX_PAGE_SIZE:
        raise SimError(400, "bad_page_size")
    if snapshot and snapshot != st.snapshot:
        raise SimError(410, "snapshot_expired")
    total = len(st.view)
    pages = max(1, math.ceil(total / size))
    if not 1 <= page <= pages:
        raise SimError(404, "no_such_page")
    start = (page - 1) * size
    if st.faults.shift_after_page is not None and page > st.faults.shift_after_page:
        start -= 1
    items = []
    for i in st.view.indices[max(0, start) : min(start + size, total)]:
        r = st.view.record(i)
        items.append({"id": r["id"], "revision": r["revision"], "updated_at": r["updated_at"]})
    current = st.snapshot
    st.pages_served += 1
    if st.pages_served == st.faults.snapshot_change_after_pages:
        st.epoch += 1
    return {
        "snapshot": current,
        "page": page,
        "page_size": size,
        "total_records": total,
        "total_pages": pages,
        "items": items,
        "next_page": page + 1 if page < pages else 0,
    }


async def core_record(st: SimState, rid: str) -> dict[str, Any]:
    idx = ds.record_index(rid)
    if idx is None or not st.view.exists(idx):
        raise SimError(404, "no_such_record")
    st.detail_hits[rid] += 1
    hit = st.detail_hits[rid]
    f = st.faults
    if rid in f.fail_records:
        raise SimError(f.fail_records[rid], "injected_failure")
    if rid in f.flaky_records and hit <= f.flaky_records[rid][1]:
        raise SimError(f.flaky_records[rid][0], "injected_transient_failure", f.flaky_retry_after_s)
    if rid in f.stall_records and hit <= f.stall_records[rid][1]:
        await asyncio.sleep(f.stall_records[rid][0])
    if rid in f.malformed_records:
        raise Malformed()
    return st.view.record(idx)


def core_resource(st: SimState, uid: str) -> dict[str, Any]:
    idx = ds.resource_index(uid)
    if idx is None or idx >= st.spec.resources:
        raise SimError(404, "no_such_resource")
    return st.view.resource(uid)


# --- REST front end ------------------------------------------------------------------------------

STATE: web.AppKey[SimState] = web.AppKey("state", SimState)
Handler = Callable[[web.Request], Awaitable[web.StreamResponse]]


def _error(e: SimError) -> web.Response:
    headers = {} if e.retry_after is None else {"Retry-After": str(e.retry_after)}
    return web.json_response({"error": e.code}, status=e.status, headers=headers)


@web.middleware
async def _account(request: web.Request, handler: Handler) -> web.StreamResponse:
    st = request.app[STATE]
    route = request.match_info.route.name
    if route is None or route.startswith("sim_"):
        return await handler(request)
    try:
        async with admit(st, route):
            return await handler(request)
    except SimError as e:
        return _error(e)


async def _json(request: web.Request, route: str, payload: dict[str, Any]) -> web.Response:
    st = request.app[STATE]
    body = json.dumps(payload).encode()
    headers = {"Vary": "Accept-Encoding"}
    if "gzip" in request.headers.get("Accept-Encoding", ""):
        body = gzip.compress(body, compresslevel=st.faults.gzip_level)
        headers["Content-Encoding"] = "gzip"
    await transmit(st, route, len(body))
    return web.Response(body=body, content_type="application/json", headers=headers)


async def metadata(request: web.Request) -> web.Response:
    st = request.app[STATE]
    return await _json(
        request,
        "metadata",
        {
            "api_version": "1",
            "generator_version": ds.GENERATOR_VERSION,
            "seed": st.spec.seed,
            "record_count": len(st.view),
            "mutation": st.view.m.__dict__,
            "snapshot": st.snapshot,
            "max_page_size": MAX_PAGE_SIZE,
            "capabilities": {
                "snapshot_tokens": True,
                "random_page_access": True,
                "grpc": st.grpc_target,
            },
        },
    )


async def list_records(request: web.Request) -> web.Response:
    st = request.app[STATE]
    q = request.query
    try:
        page = int(q.get("page", "1"))
        size = int(q.get("page_size", "100"))
    except ValueError:
        raise SimError(400, "bad_paging_parameter") from None
    body = core_list(st, page, size, q.get("snapshot"))
    nxt = body.pop("next_page")
    body["links"] = {
        "next": str(
            request.url.with_query(
                {"page": str(nxt), "page_size": str(size), "snapshot": body["snapshot"]}
            )
        )
        if nxt
        else None
    }
    return await _json(request, "list", body)


async def get_record(request: web.Request) -> web.StreamResponse:
    st = request.app[STATE]
    rid = request.match_info["id"]
    try:
        body = await core_record(st, rid)
    except Malformed:
        return web.Response(text='{"id": "' + rid + '", "title": ', content_type="application/json")
    owner = str(body.pop("owner"))
    body["owner"] = {
        "id": owner,
        "href": str(request.url.with_path(f"/api/v1/resources/{owner}").with_query(None)),
    }
    return await _json(request, "detail", body)


async def get_resource(request: web.Request) -> web.Response:
    return await _json(
        request, "resource", core_resource(request.app[STATE], request.match_info["id"])
    )


async def sim_stats(request: web.Request) -> web.Response:
    st = request.app[STATE]
    return web.json_response(
        {
            "requests": dict(st.requests),
            "wire_bytes": dict(st.wire_bytes),
            "process_cpu_s": round(time.process_time() - st.cpu0, 4),
            "peak_inflight": st.peak_inflight,
            "rejected": st.rejected,
            "throttled": st.throttled,
            "snapshot": st.snapshot,
            "injected_delay": {
                "configured_ms": st.faults.latency_ms,
                "count": st.delay_count,
                "mean_ms": round(st.delay_seconds / st.delay_count * 1000, 3)
                if st.delay_count
                else None,
                "max_ms": round(st.delay_max * 1000, 3),
            },
        }
    )


async def sim_reset(request: web.Request) -> web.Response:
    st = request.app[STATE]
    st.requests.clear()
    st.wire_bytes.clear()
    st.cpu0 = time.process_time()
    st.peak_inflight = 0
    st.rejected = 0
    st.throttled = 0
    st.tokens_at = 0.0
    st.link_free = 0.0
    st.detail_hits.clear()
    st.delay_count, st.delay_seconds, st.delay_max = 0, 0.0, 0.0
    return web.json_response({"ok": True})


async def sim_mutate(request: web.Request) -> web.Response:
    """Replace the served dataset with base + mutation (query: epoch, change, insert, delete,
    resource_change). The snapshot token changes; the port (and so the source identity) stays."""
    st = request.app[STATE]
    q = request.query
    try:
        m = ds.Mutation(
            epoch=int(q.get("epoch", "1")),
            change=float(q.get("change", "0")),
            insert=int(q.get("insert", "0")),
            delete=float(q.get("delete", "0")),
            resource_change=float(q.get("resource_change", "0")),
        )
        st.view = ds.View(st.spec, m)
    except ValueError as e:
        return web.json_response({"error": str(e)}, status=400)
    return web.json_response({"mutation": m.__dict__, "records": len(st.view)})


def build_app(spec: ds.DatasetSpec, faults: Faults | None = None) -> web.Application:
    app = web.Application(middlewares=[_account])
    app[STATE] = SimState(spec, faults or Faults())
    app.router.add_get("/api/v1/metadata", metadata, name="metadata")
    app.router.add_get("/api/v1/records", list_records, name="list")
    app.router.add_get("/api/v1/records/{id}", get_record, name="detail")
    app.router.add_get("/api/v1/resources/{id}", get_resource, name="resource")
    app.router.add_get("/_sim/stats", sim_stats, name="sim_stats")
    app.router.add_post("/_sim/reset", sim_reset, name="sim_reset")
    app.router.add_post("/_sim/mutate", sim_mutate, name="sim_mutate")
    return app


async def serve(app: web.Application, host: str, port: int) -> tuple[web.AppRunner, str]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((host, port))
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.SockSite(runner, sock).start()
    return runner, f"http://{host}:{sock.getsockname()[1]}"


# --- gRPC front end ------------------------------------------------------------------------------

_GRPC_CODE = {
    400: "INVALID_ARGUMENT",
    401: "UNAUTHENTICATED",
    403: "PERMISSION_DENIED",
    404: "NOT_FOUND",
    410: "FAILED_PRECONDITION",
    429: "RESOURCE_EXHAUSTED",
    500: "INTERNAL",
    502: "UNAVAILABLE",
    503: "UNAVAILABLE",
    504: "UNAVAILABLE",
}


async def serve_grpc(app: web.Application, host: str, port: int) -> tuple[Any, str]:
    """Start the gRPC front end on the same state as ``app``. Needs grpcio + protobuf."""
    import grpc
    from grpc import aio

    from ingestflux.adapters import synthetic_wire_pb2 as pb

    st = app[STATE]

    async def guarded(route: str, context: Any, produce: Callable[[], Awaitable[bytes]]) -> bytes:
        try:
            async with admit(st, route):
                body = await produce()
                await transmit(st, route, len(body))
                return body
        except SimError as e:
            code = getattr(grpc.StatusCode, _GRPC_CODE.get(e.status, "UNKNOWN"))
            md = () if e.retry_after is None else (("retry-after", str(e.retry_after)),)
            await context.abort(code, e.code, trailing_metadata=md)
            raise AssertionError("unreachable") from None

    async def list_records(req: Any, context: Any) -> bytes:
        async def produce() -> bytes:
            b = core_list(st, req.page or 1, req.page_size or 100, req.snapshot or None)
            return bytes(
                pb.ListResponse(
                    snapshot=b["snapshot"],
                    page=b["page"],
                    page_size=b["page_size"],
                    total_records=b["total_records"],
                    total_pages=b["total_pages"],
                    items=[pb.ListItem(**i) for i in b["items"]],
                    next_page=b["next_page"],
                ).SerializeToString()
            )

        return await guarded("list", context, produce)

    async def get_record(req: Any, context: Any) -> bytes:
        async def produce() -> bytes:
            try:
                r = await core_record(st, req.id)
            except Malformed:
                return b"\x0a\xff\xff\xff\xff\x0f"  # truncated length-delimited field
            msg = pb.RecordDetail(
                id=r["id"],
                revision=r["revision"],
                updated_at=r["updated_at"],
                title=r["title"],
                status=r["status"],
                tags=r["tags"],
                owner=pb.ResourceRef(id=r["owner"]),
                description=r["description"],
            )
            if r["priority"] is not None:
                msg.priority = r["priority"]
            return bytes(msg.SerializeToString())

        return await guarded("detail", context, produce)

    async def get_resource(req: Any, context: Any) -> bytes:
        async def produce() -> bytes:
            return bytes(pb.Resource(**core_resource(st, req.id)).SerializeToString())

        return await guarded("resource", context, produce)

    def method(fn: Any, req_type: Any) -> Any:
        return grpc.unary_unary_rpc_method_handler(
            fn, request_deserializer=req_type.FromString, response_serializer=None
        )

    server = aio.server()
    server.add_generic_rpc_handlers(
        (
            grpc.method_handlers_generic_handler(
                GRPC_SERVICE,
                {
                    "ListRecords": method(list_records, pb.ListRequest),
                    "GetRecord": method(get_record, pb.RecordRequest),
                    "GetResource": method(get_resource, pb.ResourceRequest),
                },
            ),
        )
    )
    bound = server.add_insecure_port(f"{host}:{port}")
    await server.start()
    target = f"{host}:{bound}"
    st.grpc_target = target
    return server, target


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        prog="ingestflux-sim",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--grpc-port", type=int, help="also serve gRPC on this port (0 = any)")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--records", type=int, default=1000)
    p.add_argument("--resources", type=int, default=50)
    p.add_argument("--description-bytes", type=int, default=200)
    p.add_argument("--latency-ms", type=float, default=0.0)
    p.add_argument("--bandwidth-mbps", type=float, help="shared link for response bodies")
    p.add_argument("--gzip-level", type=int, default=6)
    p.add_argument("--max-concurrency", type=int, help="server capacity (requests in service)")
    p.add_argument(
        "--reject-overload",
        action="store_true",
        help="reject requests beyond capacity with 503 instead of queueing them",
    )
    p.add_argument("--overload-retry-after", type=int, help="Retry-After seconds on rejections")
    p.add_argument("--latency-jitter-ms", type=float, default=0.0)
    p.add_argument("--rate-limit-rps", type=float, help="token-bucket limit; excess gets 429")
    p.add_argument("--rate-limit-burst", type=int, default=10)
    p.add_argument(
        "--capacity-change",
        metavar="AFTER_REQUESTS:CAPACITY",
        help="change --max-concurrency after N requests (with --reject-overload)",
    )
    p.add_argument(
        "--fail-record",
        action="append",
        default=[],
        metavar="ID[:STATUS]",
        help="make a record's detail endpoint fail (default status 500)",
    )
    a = p.parse_args(argv)
    fails = {}
    for item in a.fail_record:
        rid, _, status = item.partition(":")
        fails[rid] = int(status or 500)
    spec = ds.DatasetSpec(a.seed, a.records, a.resources, a.description_bytes)
    change = None
    if a.capacity_change:
        n, _, cap = a.capacity_change.partition(":")
        change = (int(n), int(cap))
    faults = Faults(
        latency_ms=a.latency_ms,
        latency_jitter_ms=a.latency_jitter_ms,
        rate_limit_rps=a.rate_limit_rps,
        rate_limit_burst=a.rate_limit_burst,
        capacity_change=change,
        max_concurrency=a.max_concurrency,
        reject_overload=a.reject_overload,
        overload_retry_after_s=a.overload_retry_after,
        fail_records=fails,
        bandwidth_mbps=a.bandwidth_mbps,
        gzip_level=a.gzip_level,
    )

    if sys.platform == "win32":
        # Default Windows timer granularity (~15.6 ms) quantizes asyncio.sleep (latency and the
        # bandwidth link); request 1 ms. The effect is measured: /_sim/stats -> injected_delay.
        import ctypes

        ctypes.windll.winmm.timeBeginPeriod(1)

    async def run() -> None:
        app = build_app(spec, faults)
        runner, url = await serve(app, a.host, a.port)
        print(f"ingestflux-sim listening on {url}", flush=True)
        grpc_server = None
        if a.grpc_port is not None:
            grpc_server, target = await serve_grpc(app, a.host, a.grpc_port)
            print(f"ingestflux-sim grpc on {target}", flush=True)
        try:
            await asyncio.Event().wait()
        finally:
            if grpc_server is not None:
                await grpc_server.stop(None)
            await runner.cleanup()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
