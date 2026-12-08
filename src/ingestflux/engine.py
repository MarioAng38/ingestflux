"""Ingestion coordinator: bounded, order-preserving concurrent fetch; strict mode only.

Counting units (all counts are *record references* unless noted):
  pages            list responses accepted
  discovered       references seen in listing pages (includes duplicates)
  unique           distinct record ids among discovered
  duplicates       discovered - unique (strict mode fails on the first one)
  remote_fetched   records whose detail was fetched from the source in this run
  cache_reused     records whose row came from the previous generation's cache (revision and
                   every dependency revision unchanged)
  cache_miss / cache_revision_changed / cache_dependency_changed / cache_unverifiable
                   records that were fetched instead, by reason
  processed        records transformed into an output row
  failed           records that could not be processed (strict mode: run fails, so 0 on success)
  published        data rows in the committed CSV, re-counted from disk after staging
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import tempfile
import time
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import __version__, incremental, tuning
from .config import Config
from .control import AimdController, AimdPolicy, Limiter
from .errors import (
    ConfigError,
    DeadlineExceeded,
    IngestFluxError,
    IntegrityError,
    MalformedResponse,
    SnapshotExpired,
)
from .incremental import CachedRow, CacheReader, CacheWriter
from .output import CsvSink, verify_csv
from .publish import Publisher, crashpoint
from .sharing import SharedCache
from .source import Adapter, Page, Record, RecordRef
from .telemetry import Telemetry
from .transport import Http, RetryPolicy, redact

SNAPSHOT_VERIFIED = "snapshot_verified"
WRITE_BATCH = 256  # rows per writer-thread hand-off
BEST_EFFORT = "best_effort"
# Counters describing one traversal; reset when a traversal is restarted (HTTP counts are not:
# every request really happened and must still reconcile with the server).
TRAVERSAL_COUNTERS = (
    "pages",
    "discovered",
    "unique",
    "duplicates",
    "processed",
    "remote_fetched",
    "cache_reused",
    "cache_miss",
    "cache_revision_changed",
    "cache_dependency_changed",
    "cache_unverifiable",
)


class Coverage:
    """Pagination and identity invariants checked while streaming."""

    def __init__(self, telemetry: Telemetry, max_pages: int) -> None:
        self.c = telemetry.counters
        self.max_pages = max_pages
        self.snapshot: str | None = None
        self.total: int | None = None
        self.seen: set[str] = set()  # O(unique ids) memory; see docs/ARCHITECTURE.md

    def page(self, p: Page) -> None:
        self.c["pages"] += 1
        n = self.c["pages"]
        if n > self.max_pages:
            raise IntegrityError(f"more than source.max_pages={self.max_pages} pages")
        if p.number is not None and p.number != n:
            raise IntegrityError(f"expected page {n}, source returned page {p.number}")
        if p.snapshot is not None:
            if self.snapshot is None:
                self.snapshot = p.snapshot
            elif p.snapshot != self.snapshot:
                raise SnapshotExpired("snapshot token changed during traversal")
        if p.total is not None:
            if self.total is None:
                self.total = p.total
            elif p.total != self.total:
                raise IntegrityError("declared total changed during traversal")

    def ref(self, r: RecordRef) -> None:
        self.c["discovered"] += 1
        if r.id in self.seen:
            self.c["duplicates"] += 1
            raise IntegrityError(f"duplicate record id in listing: {r.id!r}")
        self.seen.add(r.id)
        self.c["unique"] = len(self.seen)

    def finish(self, adapter: Adapter) -> str:
        if self.total is not None and len(self.seen) != self.total:
            raise IntegrityError(
                f"listing yielded {len(self.seen)} unique records, source declared {self.total}"
            )
        if adapter.snapshot_tokens and self.snapshot is not None and self.total is not None:
            return SNAPSHOT_VERIFIED
        return BEST_EFFORT


def source_key(cfg: Config, adapter: Adapter) -> str:
    """Identity of a source for per-source state (tuned settings). No credentials."""
    return f"{adapter.name}:{redact(cfg.source.base_url)}"


def wire_family(wire: str) -> str:
    return "grpc" if wire == "grpc" else "rest"


def available_wires(cfg: Config, adapter: Adapter) -> list[str]:
    offered = list(getattr(adapter, "wires", ("json", "json-gzip")))
    if not cfg.source.grpc_target and "grpc" in offered:
        offered.remove("grpc")
    return offered


def resolve_wire(cfg: Config, adapter: Adapter) -> tuple[str, str]:
    """(wire, reason). Explicit source.wire wins; auto uses a fresh tuned wire, else json."""
    offered = available_wires(cfg, adapter)
    w = cfg.source.wire
    if w != "auto":
        if w not in offered:
            need = (
                " (set source.grpc_target)"
                if w == "grpc" and "grpc" in getattr(adapter, "wires", ())
                else ""
            )
            raise ConfigError(f"source.wire = {w!r} is not available for this source{need}")
        return w, f"{w}: source.wire = {w}"
    tuned = tuning.load(
        Path(cfg.output.directory), source_key(cfg, adapter), cfg.run.tuning_max_age_s
    )
    if tuned is not None and tuned.get("wire") in offered:
        return str(tuned["wire"]), f"{tuned['wire']}: tuned setting from {tuned['measured_at']}"
    return "json", "json: auto mode, no fresh tuned wire for this source"


def with_wire(cfg: Config, wire: str) -> Config:
    return dataclasses.replace(cfg, source=dataclasses.replace(cfg.source, wire=wire))


def resolve_concurrency(cfg: Config, adapter: Adapter) -> tuple[bool, int, str]:
    """(adaptive, limit, reason). Explicit run.adaptive wins; in auto mode a fresh tuned fixed
    setting for this source is used, otherwise AIMD (ADR 0009)."""
    r = cfg.run
    if r.adaptive is True:
        return True, r.concurrency, "adaptive: run.adaptive = true"
    if r.adaptive is False:
        return False, r.concurrency, "fixed: run.adaptive = false"
    tuned = tuning.load(Path(cfg.output.directory), source_key(cfg, adapter), r.tuning_max_age_s)
    if tuned is not None:
        limit = min(int(tuned["concurrency"]), r.max_concurrency)
        return False, limit, f"fixed {limit}: tuned setting from {tuned['measured_at']}"
    return True, r.concurrency, "adaptive: auto mode, no fresh tuned setting for this source"


@contextlib.asynccontextmanager
async def _client(
    cfg: Config, t: Telemetry, headers: dict[str, str] | None, adapter: Adapter
) -> AsyncIterator[Http]:
    """HTTP session (+ gRPC channel when source.wire = grpc) + retry policy + linked-resource
    sharing, all closed on every exit path. ``cfg.source.wire`` must already be resolved."""
    h, cc = cfg.http, cfg.cache
    retry = RetryPolicy(
        h.max_attempts,
        h.backoff_base_s,
        h.backoff_max_s,
        h.max_retry_after_s,
        h.retry_budget_ratio,
        # One congestion event can fail every in-flight request once; retrying each once is
        # not a storm. A floor below the concurrency ceiling let a single momentary blip fail a
        # run (found in the Phase 3 rate-limit benchmark).
        max(h.retry_budget_min, cfg.run.ceiling + 1),
    )
    async with Http(
        cfg.source.base_url,
        t,
        connect_timeout_s=h.connect_timeout_s,
        read_timeout_s=h.read_timeout_s,
        max_response_bytes=h.max_response_bytes,
        max_connections=cfg.run.ceiling + cfg.source.parallel_pages,  # + page fetches
        allow_insecure_loopback=cfg.source.allow_insecure_loopback,
        headers=headers,
        retry=retry,
        max_requests_per_s=h.max_requests_per_s,
        accept_gzip=cfg.source.wire == "json-gzip",
    ) as http:
        if cc.single_flight or cc.shared_max_entries > 0:
            http.shared = SharedCache(
                t,
                max_entries=cc.shared_max_entries,
                ttl_s=cc.shared_ttl_s,
                single_flight=cc.single_flight,
            )
        try:
            if cfg.source.wire == "grpc":
                from .wire_grpc import GrpcClient

                async with GrpcClient(
                    cfg.source.grpc_target,
                    str(getattr(adapter, "grpc_service", "")),
                    t,
                    timeout_s=h.read_timeout_s,
                    max_response_bytes=h.max_response_bytes,
                    allow_insecure_loopback=cfg.source.allow_insecure_loopback,
                    retry=retry,
                    max_requests_per_s=h.max_requests_per_s,
                    metadata=tuple((k.lower(), v) for k, v in (headers or {}).items()),
                ) as grpc_client:
                    grpc_client.shared = http.shared
                    http.grpc = grpc_client
                    yield http
            else:
                yield http
        finally:
            if http.shared is not None:
                t.counters["shared_cache_entries_at_end"] = len(http.shared)
                await http.shared.aclose()


async def _run_pipeline(
    cfg: Config,
    adapter: Adapter,
    http: Http,
    limiter: Limiter,
    cov: Coverage,
    sink: CsvSink,
    t: Telemetry,
    max_records: int | None = None,
    reader: CacheReader | None = None,
    writer: CacheWriter | None = None,
) -> None:
    deadline = asyncio.timeout(cfg.run.deadline_s)
    try:
        async with deadline:
            await _pipeline(cfg, adapter, http, limiter, cov, sink, t, max_records, reader, writer)
    except TimeoutError:
        if not deadline.expired():
            raise
        raise DeadlineExceeded(f"run deadline of {cfg.run.deadline_s}s exceeded") from None


async def export(
    cfg: Config,
    adapter: Adapter,
    telemetry: Telemetry | None = None,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run one export and publish it. Returns the committed manifest. Raises on any failure,
    in which case the previously committed generation is left untouched."""
    t = telemetry or Telemetry()
    started = datetime.now(UTC)
    t0 = time.perf_counter()
    adaptive, limit, decision = resolve_concurrency(cfg, adapter)
    wire, wire_reason = resolve_wire(cfg, adapter)
    cfg = with_wire(cfg, wire)
    cpu0 = time.process_time()
    identity = incremental.Identity(
        incremental.FORMAT,
        source_key(cfg, adapter),
        adapter.name,
        str(getattr(adapter, "version", "0")),
        tuple(adapter.columns),
        cfg.output.formula_escape,
        wire_family(wire),
    )
    with Publisher(Path(cfg.output.directory), cfg.output.keep_generations) as pub:
        previous = pub.current()
        reader: CacheReader | None = None
        cache_status = "disabled: incremental.enabled = false"
        if cfg.incremental.enabled:
            prev_dir = pub.generations_dir / previous if previous else None
            reader, cache_status = CacheReader.open(prev_dir, pub.current_manifest(), identity)
        gen, staging = pub.begin()
        try:
            for attempt in range(cfg.source.max_restarts + 1):
                cov = Coverage(t, cfg.source.max_pages)
                sink = CsvSink(staging / "records.csv", adapter.columns, cfg.output.formula_escape)
                writer = (
                    CacheWriter(staging / incremental.FILE, identity)
                    if cfg.incremental.enabled
                    else None
                )
                done = False
                try:
                    async with _client(cfg, t, headers, adapter) as http:
                        r = cfg.run
                        limiter = Limiter(limit)
                        if adaptive:
                            policy = AimdPolicy(
                                initial=limit,
                                minimum=r.min_concurrency,
                                maximum=r.max_concurrency,
                                decrease_factor=r.decrease_factor,
                                latency_tolerance=r.latency_tolerance,
                            )
                            controller = AimdController(limiter, policy, t)
                            http.observer = controller.observe
                            if http.grpc is not None:
                                http.grpc.observer = controller.observe
                            concurrency_report = controller.summary
                        else:
                            concurrency_report = lambda: {"mode": "fixed", "limit": limit}  # noqa: E731
                        await _run_pipeline(
                            cfg, adapter, http, limiter, cov, sink, t, None, reader, writer
                        )
                    done = True
                except SnapshotExpired:
                    if attempt == cfg.source.max_restarts:
                        raise
                    # The partial traversal is discarded entirely; only HTTP counts carry over.
                    t.counters["traversal_restarts"] += 1
                    for k in TRAVERSAL_COUNTERS:
                        t.counters[k] = 0
                finally:
                    sink.close()
                    if writer is not None and not done:
                        writer.abort()
                if done:
                    break
            if reader is not None:
                # Release the previous generation's cache file before commit: retention cleanup
                # deletes old generations, and Windows cannot delete a file that is still open.
                reader.close()
            cache_entry = None
            if writer is not None:
                cache_rows, cache_sha = writer.close()
                if cache_rows != t.counters["processed"]:
                    raise IntegrityError(
                        f"cache has {cache_rows} rows, processed {t.counters['processed']}"
                    )
                cache_entry = {
                    "file": incremental.FILE,
                    "rows": cache_rows,
                    "sha256": cache_sha,
                    "identity": identity.fingerprint(),
                    "identity_detail": {**identity.__dict__, "columns": list(identity.columns)},
                }
            consistency = cov.finish(adapter)
            crashpoint("staged")
            rows, nbytes, digest = verify_csv(sink.path, adapter.columns)
            if rows != t.counters["processed"]:
                raise IntegrityError(f"staged {rows} rows, processed {t.counters['processed']}")
            t.counters["published"] = rows
            t.counters.setdefault("failed", 0)
            crashpoint("validated")
            manifest = {
                "format": 1,
                "generation": gen,
                "previous_generation": previous,
                "ingestflux_version": __version__,
                "adapter": adapter.name,
                "source": redact(cfg.source.base_url),
                "snapshot": cov.snapshot,
                "consistency": consistency,
                "mode": "strict",
                "started_at": started.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "wall_seconds": round(time.perf_counter() - t0, 4),
                "outputs": {
                    "records.csv": {
                        "rows": rows,
                        "bytes": nbytes,
                        "sha256": digest,
                        "columns": list(adapter.columns),
                    }
                },
                "concurrency": {"decision": decision, **concurrency_report()},
                "wire": {"format": wire, "decision": wire_reason},
                "cpu_seconds": round(time.process_time() - cpu0, 3),
                "cache": cache_entry,
                "incremental": {
                    "status": cache_status,
                    **{
                        k: t.counters[k]
                        for k in TRAVERSAL_COUNTERS
                        if k.startswith("cache_") or k == "remote_fetched"
                    },
                },
                "config": {
                    "concurrency": cfg.run.concurrency,
                    "adaptive": cfg.run.adaptive,
                    "max_concurrency": cfg.run.ceiling,
                    "window": cfg.run.effective_window,
                    "single_flight": cfg.cache.single_flight,
                    "shared_max_entries": cfg.cache.shared_max_entries,
                    "shared_ttl_s": cfg.cache.shared_ttl_s,
                    "max_requests_per_s": cfg.http.max_requests_per_s,
                    "max_attempts": cfg.http.max_attempts,
                    "page_size": cfg.source.page_size,
                    "parallel_pages": cfg.source.parallel_pages,
                    "max_restarts": cfg.source.max_restarts,
                    "incremental": cfg.incremental.enabled,
                    "formula_escape": cfg.output.formula_escape,
                },
                "telemetry": t.snapshot(),
                "derived": {
                    # Each hit/follower is a linked-resource GET that would otherwise have been
                    # sent: directly established, not estimated.
                    "shared_requests_avoided": t.counters["shared_cache_hits"]
                    + t.counters["single_flight_followers"],
                },
            }
            pub.commit(gen, staging, manifest)
        except BaseException:
            pub.abort(staging)
            raise
        finally:
            if reader is not None:
                reader.close()
    return manifest


async def probe(
    cfg: Config,
    adapter: Adapter,
    concurrency: int,
    max_records: int,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Trial run for discovery (``ingestflux tune``): fetch and serialize the first
    ``max_records`` records at a fixed concurrency. Publishes nothing and never touches the
    output directory. Completeness checks do not apply to a partial traversal; per-record
    identity checks do."""
    t = telemetry = Telemetry()
    t0 = time.perf_counter()
    cpu0 = time.process_time()
    error = None
    with tempfile.TemporaryDirectory(prefix="ingestflux-probe-") as tmp:
        sink = CsvSink(Path(tmp) / "probe.csv", adapter.columns, cfg.output.formula_escape)
        try:
            if cfg.source.wire == "auto":
                cfg = with_wire(cfg, resolve_wire(cfg, adapter)[0])
            async with _client(cfg, t, headers, adapter) as http:
                cov = Coverage(t, cfg.source.max_pages)
                await _run_pipeline(
                    cfg, adapter, http, Limiter(concurrency), cov, sink, t, max_records
                )
        except IngestFluxError as e:
            error = f"{type(e).__name__}: {e}"
        finally:
            sink.close(durable=False)
    wall = time.perf_counter() - t0
    requests = sum(telemetry.requests.values())
    retries = t.counters.get("http_retries", 0)
    records = t.counters.get("processed", 0)
    return {
        "concurrency": concurrency,
        "records": records,
        "wall_s": round(wall, 4),
        "records_per_s": round(records / wall, 2) if wall > 0 and error is None else 0.0,
        "requests": requests,
        "retries": retries,
        "retry_rate": round(retries / requests, 4) if requests else 0.0,
        "wire": cfg.source.wire,
        "wire_bytes": telemetry.wire_bytes_received,
        "wire_bytes_per_record": round(telemetry.wire_bytes_received / records, 1)
        if records
        else 0,
        "cpu_s": round(time.process_time() - cpu0, 4),
        "error": error,
    }


async def _prefetch_pages(
    adapter: Any, http: Http, k: int, t: Telemetry
) -> AsyncGenerator[Page, None]:
    """Pages in order, up to ``k`` fetched concurrently, all pinned to page 1's snapshot.
    Only used when the adapter's contract declares random page access *and* snapshot tokens."""
    first: Page = await adapter.fetch_page(http, 1, None)
    yield first
    if first.total_pages is None or first.snapshot is None:
        raise MalformedResponse("parallel pagination needs total_pages and a snapshot token")
    pending: deque[asyncio.Task[Page]] = deque()
    nxt = 2
    try:
        while nxt <= first.total_pages or pending:
            while nxt <= first.total_pages and len(pending) < k:
                pending.append(asyncio.create_task(adapter.fetch_page(http, nxt, first.snapshot)))
                nxt += 1
            t.peak("pages_inflight", len(pending))
            yield await pending.popleft()
    finally:
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)


def _page_stream(cfg: Config, adapter: Adapter, http: Http, t: Telemetry) -> Any:
    k = cfg.source.parallel_pages
    if (
        k > 1
        and getattr(adapter, "random_page_access", False)
        and adapter.snapshot_tokens
        and hasattr(adapter, "fetch_page")
    ):
        t.counters["parallel_pagination"] = 1
        return _prefetch_pages(adapter, http, k, t)
    return adapter.pages(http)


async def _pipeline(
    cfg: Config,
    adapter: Adapter,
    http: Http,
    limiter: Limiter,
    cov: Coverage,
    sink: CsvSink,
    t: Telemetry,
    max_records: int | None = None,
    reader: CacheReader | None = None,
    writer: CacheWriter | None = None,
) -> None:
    """Fetch records concurrently, write them in enumeration order.

    ``pending`` is an ordered deque of per-record tasks. At most ``limiter.limit`` of them hold a
    permit (are fetching); at most ``window`` exist at all (fetching, or done and waiting for
    every earlier record to be written). When the window is full the producer stops reading pages
    and waits for the head - that is the back-pressure path, and why memory is O(window + batch),
    not O(dataset). The first failure in any task aborts the run immediately rather than when the
    failed record reaches the head; every task is cancelled and awaited before returning.

    With a cache ``reader``, a record whose listing revision equals the cached one is *reused*
    if every linked-resource dependency still has its cached revision (revalidated through the
    shared single-flight cache, so once per run per resource); otherwise it is fetched.

    Rows (and cache entries) are written in batches on a worker thread, so a slow disk stalls
    only the writer - never the event loop, which would inflate the request latencies the
    adaptive controller reads as server congestion.
    """
    window = cfg.run.effective_window
    abort = asyncio.Event()
    errors: list[BaseException] = []
    sched_wait = t.timer("scheduler_wait")  # record queued -> fetch started
    order_wait = t.timer("reorder_wait")  # fetch done -> handed to the writer
    write_wait = t.timer("writer_batch")  # one batch written by the worker thread
    c = t.counters
    batch: list[Record] = []
    revalidate = getattr(adapter, "revalidate", None)

    async def obtain(ref: RecordRef, hit: CachedRow | None) -> tuple[Record, float]:
        queued = time.perf_counter()
        try:
            await limiter.acquire()
            try:
                t.peak("limiter_active", limiter.active)
                sched_wait.add(time.perf_counter() - queued)
                rec = None
                if hit is not None:
                    assert revalidate is not None or not hit.dependencies
                    for url, rev in hit.dependencies.items():
                        if await revalidate(http, url) != rev:  # type: ignore[misc]
                            c["cache_dependency_changed"] += 1
                            break
                    else:
                        rec = Record(ref.id, ref.revision, hit.row, hit.dependencies)
                        c["cache_reused"] += 1
                if rec is None:
                    rec = await adapter.fetch(http, ref)
                    c["remote_fetched"] += 1
            finally:
                limiter.release()
        except Exception as e:
            if not errors:
                errors.append(e)
                abort.set()
            raise
        return rec, time.perf_counter()

    def write_job(recs: list[Record]) -> None:
        sink.write_many([r.row for r in recs])
        if writer is not None:
            writer.add_many(recs)

    pending: deque[tuple[RecordRef, asyncio.Task[tuple[Record, float]]]] = deque()
    abort_wait = asyncio.create_task(abort.wait())

    async def flush() -> None:
        if not batch:
            return
        recs = batch.copy()
        batch.clear()
        w0 = time.perf_counter()
        job = asyncio.ensure_future(asyncio.to_thread(write_job, recs))
        try:
            await asyncio.shield(job)
        except asyncio.CancelledError:
            # Never let the caller close the files while the thread is still writing to them.
            while not job.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.wait({job})
            raise
        write_wait.add(time.perf_counter() - w0)
        first = c["processed"] == 0
        c["processed"] += len(recs)
        if first:
            crashpoint("mid_stream")

    async def write_head() -> None:
        ref, task = pending[0]
        if not task.done():
            await asyncio.wait((task, abort_wait), return_when=asyncio.FIRST_COMPLETED)
        if errors:
            raise errors[0]
        pending.popleft()
        rec, done_at = task.result()
        order_wait.add(time.perf_counter() - done_at)
        if rec.id != ref.id or rec.revision != ref.revision:
            raise IntegrityError(
                f"detail for {ref.id!r} has id/revision {rec.id!r}/{rec.revision!r}, "
                f"listing said {ref.id!r}/{ref.revision!r}"
            )
        batch.append(rec)
        if len(batch) >= WRITE_BATCH:
            await flush()

    def eligible(ref: RecordRef, cached: dict[str, CachedRow]) -> CachedRow | None:
        if reader is None:
            return None
        hit = cached.get(ref.id)
        if hit is None:
            c["cache_miss"] += 1
            return None
        if hit.revision != ref.revision:
            c["cache_revision_changed"] += 1
            return None
        if hit.dependencies and revalidate is None:
            c["cache_unverifiable"] += 1  # dependencies cannot be checked: do not trust
            return None
        return hit

    produced = 0
    try:
        async with contextlib.aclosing(_page_stream(cfg, adapter, http, t)) as pages:
            async for page in pages:
                cov.page(page)
                cached = reader.lookup([r.id for r in page.refs]) if reader else {}
                for ref in page.refs:
                    cov.ref(ref)
                    if errors:
                        raise errors[0]
                    while len(pending) >= window:
                        await write_head()
                    pending.append((ref, asyncio.create_task(obtain(ref, eligible(ref, cached)))))
                    t.peak("window", len(pending))
                    produced += 1
                    if produced == max_records:
                        break
                if produced == max_records:
                    break
        while pending:
            await write_head()
        await flush()
    finally:
        tasks = [abort_wait, *(task for _, task in pending)]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def validate(root: Path) -> dict[str, Any]:
    """Re-verify the committed generation against its manifest."""
    with Publisher(root) as pub:
        manifest = pub.current_manifest()
        if manifest is None:
            raise IntegrityError(f"no committed generation in {root}")
        gen_dir = pub.generations_dir / manifest["generation"]
        for name, meta in manifest["outputs"].items():
            rows, nbytes, digest = verify_csv(gen_dir / name, tuple(meta["columns"]))
            if (rows, nbytes, digest) != (meta["rows"], meta["bytes"], meta["sha256"]):
                raise IntegrityError(f"{name} does not match its manifest")
        cache = manifest.get("cache")
        if cache and incremental.file_sha256(gen_dir / cache["file"]) != cache["sha256"]:
            raise IntegrityError(f"{cache['file']} does not match its manifest")
        return manifest
