# IngestFlux

**Reliable, measurable ingestion of paginated REST APIs.**

> Status: **Phase 4 of 8: incremental (warm) exports, parallel pagination, concurrency
> discovery.** The GitHub and IBM ETM adapters are designed but **not implemented yet** (see
> [docs/ROADMAP.md](docs/ROADMAP.md)).
> Not licensed and not published.

IngestFlux exports every record from a paginated API into a CSV file and publishes it atomically.
If the data is incomplete, inconsistent or the run crashes, the previous valid export stays in
place. Each export records how complete it can be shown to be (a consistency level), together
with its own counters and timings.

## What works today

- Deterministic **API simulator** (`ingestflux-sim`) with configurable dataset size, latency, server
  capacity and failure modes, plus ground-truth request counters.
- An **independent reference export**, used to check correctness by digest.
- **Bounded concurrent fetching.** Output is byte-identical to the sequential run. Memory and
  in-flight work are capped (`run.concurrency`, `run.window`), back-pressure reaches the source,
  and the first failure stops the run with no background work left behind.
- **Bounded retries.** Retries are limited by attempt count, by a run-wide retry budget (to stop
  retry storms), by a cap on Retry-After waits, and by a run deadline. Errors that cannot succeed
  are never retried.
- **Incremental exports:** unchanged records are reused from the previous generation's cache.
  The cache is published *inside* each generation, so output and cache cannot diverge. A record
  is reused only if its revision **and** the revisions of the linked resources it was built from
  are unchanged. A corrupted or incompatible cache is never trusted.
- **Concurrency auto mode:** `ingestflux tune` measures short trial runs and saves the cheapest
  near-best fixed setting for the source. Exports use it while it is fresh, and fall back to
  AIMD otherwise. `run.adaptive = true/false` forces either.
- **Parallel pagination,** only where the source contract allows random access to a pinned
  snapshot. A bounded traversal restart handles a snapshot that expires mid-run.
- **Wire format toggle:** `source.wire = json | json-gzip | grpc | auto`. All three formats share
  one retry, congestion and caching discipline. `tune` compares the formats the source offers
  and saves the best for auto mode. gRPC is an optional extra: `pip install -e ".[grpc]"`.
- **Adaptive concurrency (AIMD):**
  - Slow start, then additive growth while saturated.
  - One cut per congestion event, triggered by 429/5xx/timeouts or sustained latency growth.
  - Retry-After pauses the whole client.
  - Every adjustment is logged with its reason.
- **Client-side pacing** (`http.max_requests_per_s`) for provider rate limits, which concurrency
  control cannot express.
- **Single-flight + bounded cache for linked resources.** Exactly one upstream GET per distinct
  resource, verified by the server's own counts. The cache is keyed by URL and an
  authentication-scope fingerprint, and callers receive private copies.
- Transport with a same-origin URL policy, bounded response sizes and no redirect following.
- **Strict validation:** page continuity, snapshot tokens, duplicate ids, declared totals, and
  matching revisions between listing and detail.
- **Generation-based publication** with a single commit point, OS file locking, and crash recovery
  tested at 7 points using real process kills.
- A reproducible **benchmark runner** with named variants and ablations (B0–B3) that counts a run
  only when correctness is proven.

## Quick start

Windows PowerShell:
```powershell
py -3.13 -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
Start-Process -NoNewWindow ingestflux-sim -ArgumentList "--records","1000"
ingestflux export --config examples/synthetic/ingestflux.toml
ingestflux validate ingestflux-out
python -m ingestflux_sim.reference --records 1000   # expected sha256
```

Linux and macOS:
```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
ingestflux-sim --records 1000 &
ingestflux export --config examples/synthetic/ingestflux.toml
ingestflux validate ingestflux-out
python -m ingestflux_sim.reference --records 1000
```

The committed CSV is `ingestflux-out/generations/<id>/records.csv`, where `<id>` is the content
of `ingestflux-out/CURRENT`.

To see the failure behaviour, restart the simulator with `--fail-record R0000500` and export
again. The command exits with code 3, and `CURRENT` and its CSV stay byte-for-byte unchanged.

One-command benchmark, with correctness checking:
```
python benchmarks/run.py --records 1000 --latency-ms 10 --concurrency 1 16 --repeats 3
```

## Measurements

Measured on Windows 11 with CPython 3.13 and 20 logical CPUs. Client and simulator ran in
separate processes on one machine, over loopback, with **simulated** latency. Each completed run
was counted only if its output digest matched the reference and its request counts matched the
simulator's. Exports of 1,000 records:

| Scenario | Concurrency 1 (B0) | 4 | 16 | 64 |
|---|---:|---:|---:|---:|
| 10 ms latency | 24.73 s | 6.01 s | 1.50 s | **0.455 s** (54x) |
| 2 ms latency | 7.06 s | 1.68 s | 0.428 s | **0.279 s** (25x) |
| 10 ms, server capacity 8 (queueing) | n/a | 6.06 s | 3.03 s | 3.04 s (no gain past capacity) |
| 10 ms, server capacity 8 (rejecting with 503) | n/a | 6.03 s | 1 of 3 runs succeeded | **0 of 3 runs succeeded** |

- Concurrency pays when latency dominates.
- Without latency the gain is only about 2.3x, because both Python processes become CPU-bound.
- Against a capacity-limited server, a fixed concurrency is either wasted or fails.
- Memory grows with concurrency, not dataset size: 48 MiB for 50k records at concurrency 1 or 16.

Phase 3 results, same conditions (1,000 records, 10 ms latency unless stated):

| Scenario | Best fixed setting | Fixed setting too high | Adaptive (AIMD) |
|---|---|---|---|
| Unconstrained | 0.452 s (64) | n/a | 0.476 s |
| Capacity 8, rejects excess with 503 | 3.13 s (8) | 64: 0 of 3 runs succeeded | 4.21 s (cut 0.5) / 3.64 s (cut 0.7) |
| Capacity drops 32 → 8 mid-run | 3.13 s (8) | 32: 0 of 3 runs succeeded | 4.30 s |
| 300 requests/s rate limit, 2 ms latency | pacing at 280 req/s: 7.35 s | 4: 52.8 s | 0 of 3 runs succeeded (needs pacing) |

| Linked-resource sharing (concurrency 16) | Median | Requests/record |
|---|---:|---:|
| none | 1.509 s | 2.002 |
| single-flight only | 1.515 s | 1.714 |
| single-flight + cache | **0.829 s** | **1.050** |

- **Adaptive concurrency is insurance, not a speed-up.** It finished every scenario where a
  too-high fixed setting failed. It was 5–9% behind the best fixed setting when unconstrained,
  and 16–34% behind against a rejecting server.
- **It cannot honour a rate limit below one request at a time.** Pacing does.
- **Single-flight alone saves requests but not time; the cache saves both.**

Phase 4 results: repeat exports with the incremental cache, 10 ms latency, concurrency 64, sharing
on, 8 parallel pages:

| Records | Change since last run | Cold | Warm | Warm requests (cold) |
|---:|---|---:|---:|---:|
| 10,000 | 0.05% | 2.27 s | 0.58 s | 76 (10,069) |
| 10,000 | 10% of linked resources, no record revision changed | 2.28 s | 0.95 s | 2,389, exactly the dependents refetched |
| 10,000 | 100% | 2.26 s | 2.40 s (6% slower) | 10,069 |
| 100,000 | 0% | 22.09 s | 3.20 s | 249 (100,249) |

Every warm output equalled the independent reference export of the changed dataset.

Wire formats (2,000 records, 10 ms latency, concurrency 64):

| Network | json | json-gzip | grpc |
|---|---:|---:|---:|
| Loopback | **0.513 s** (545 B/record) | 0.539 s (311 B/record) | 0.720 s (328 B/record) |
| 20 Mbit/s link, text-heavy records | 2.023 s (2,345 B/record) | **0.875 s** (707 B/record) | 1.887 s (2,128 B/record) |

- **gzip wins whenever bandwidth matters.**
- **Plain JSON wins when it doesn't.**
- **Python gRPC saves bytes on structure but cost 1.5–3× the CPU per request** here
  ([ADR 0012](docs/decisions/0012-wire-formats-json-gzip-grpc.md)).

Analysis, raw data, ablations and the negative results are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md). The negative results include three controller defects
found by the benchmarks themselves; see
[ADR 0007](docs/decisions/0007-adaptive-concurrency.md).

## Documentation

| | |
|---|---|
| [ARCHITECTURE](docs/ARCHITECTURE.md) | components, data flow, memory accounting |
| [CONSISTENCY_MODEL](docs/CONSISTENCY_MODEL.md) | what "complete" means and how it is checked |
| [FAILURE_MODEL](docs/FAILURE_MODEL.md) | publication guarantees, crash matrix, exit codes |
| [THREAT_MODEL](docs/THREAT_MODEL.md) | trust boundaries, controls, residual risks |
| [BENCHMARKS](docs/BENCHMARKS.md) · [METHODOLOGY](docs/BENCHMARK_METHODOLOGY.md) | results and how they were produced |
| [ADAPTERS](docs/ADAPTERS.md) | adapter contract; GitHub and IBM ETM feasibility |
| [decisions/](docs/decisions) | architecture decision records |
| [PROVENANCE](docs/PROVENANCE.md) · [SOURCES](docs/SOURCES.md) · [RELEASE_CHECKLIST](docs/RELEASE_CHECKLIST.md) | origin, dependencies, release gates |

## Limitations (Phase 4)

- Incremental reuse is only as good as the source's revision markers. If content changes without
  a revision change, it cannot be detected.
- `ingestflux tune` costs several exports' worth of requests, and short trials can misjudge
  CPU-bound workloads. Never tune against a public API.
- AIMD does not beat a well-tuned fixed setting. Rate limits need pacing configured from the
  provider's published limit.
- Strict mode only. There is no partial-export mode yet.
- The only adapter is the synthetic one. GitHub and IBM ETM adapters are planned, and IBM ETM will
  be verified only against synthetic fixtures unless an authorized server becomes available.
- Duplicate detection keeps every record id in memory, so memory grows with dataset size
  ([BENCHMARKS](docs/BENCHMARKS.md)).
- Hosted CI (GitHub Actions) passed on Ubuntu and Windows for Python 3.11–3.15 on 2026-12-08
  (first run, before any later changes; check the Actions tab for the current state).

## License

Copyright 2026 MarioAng38. Licensed under the [Apache License, Version 2.0](LICENSE); see
also [NOTICE](NOTICE).
