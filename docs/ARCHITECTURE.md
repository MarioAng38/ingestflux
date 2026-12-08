# Architecture

Status: **Phase 4** (persistent incremental cache inside generations, parallel pagination by contract, traversal restart; concurrency auto mode + `tune`). Items marked *(planned)* do not exist in code yet.

## Responsibilities

```mermaid
flowchart TD
    CLI["cli.py<br/>argparse, exit codes"] --> CFG["config.py<br/>TOML < env < --set"]
    CLI --> ENG["engine.py<br/>export(): coordinator + invariants"]
    ENG --> PIPE["_pipeline<br/>ordered task window,<br/>fail-fast abort, writer thread"]
    PIPE --> LIM["control.py<br/>Limiter (resizable)"]
    CTL["control.py<br/>AimdController"] -->|set_limit / pause| LIM
    PIPE --> ADP["source.py contract<br/>adapters/synthetic.py"]
    ADP --> HTTP["transport.py<br/>pooled aiohttp session, bounded retries,<br/>same-origin URL policy, size caps"]
    ADP -->|get_shared_json| SH["sharing.py<br/>single-flight + LRU/TTL cache"]
    ADP -->|source.wire = grpc| GRPC["wire_grpc.py<br/>GrpcClient: same RetryingClient base"]
    SH --> HTTP
    HTTP -->|every attempt: status, latency,<br/>Retry-After| CTL
    HTTP --> API[(Remote API /<br/>ingestflux-sim)]
    ENG --> COV["Coverage<br/>page sequence, snapshot,<br/>duplicates, totals"]
    ENG --> OUT["output.py<br/>streaming CSV + verify pass"]
    ENG --> PUB["publish.py<br/>lock, staging, manifest,<br/>CURRENT commit, recovery"]
    ENG --> INC["incremental.py<br/>previous generation's cache.sqlite (read)<br/>new cache.sqlite in staging (write)"]
    CLI --> TUNE["tuning.py<br/>ingestflux tune: trial ladder,<br/>tuning.json per source"]
    TUNE -.->|auto mode| ENG
    ENG --> TEL["telemetry.py<br/>counters, bounded histograms,<br/>peak RSS"]
    HTTP --> TEL
```

| Module | Owns | Does not know about |
|---|---|---|
| `source.py` | The adapter contract (`Adapter`, `Page`, `RecordRef`, `Record`) and safe field access for untrusted JSON | HTTP details, output, publication |
| `adapters/*` | One API's URLs, pagination parsing, field mapping and declared guarantees | Concurrency, ordering, caching, files |
| `transport.py` | Connections, timeouts, origin policy, redirect refusal, body limits, error classification | What the data means |
| `engine.py` | Run lifecycle, ordering, counting, completeness invariants | Any API's wire format |
| `output.py` | CSV serialization contract and on-disk verification | Where rows came from |
| `publish.py` | Output-directory state machine and crash recovery | CSV contents |
| `ingestflux_sim` | Synthetic API, dataset generator, independent reference export | The engine (it never imports `ingestflux`) |

The engine has no GitHub- or IBM-specific code. Adapters receive the `Http` object rather than
building their own session, so the origin policy and telemetry cannot be bypassed.

## Execution model

Single-threaded `asyncio` with one `aiohttp.ClientSession` per run (ADR 0001). The pool limit is
`run.concurrency + 1`.

`engine._pipeline` (ADR 0005) keeps an ordered deque of per-record fetch tasks:

```
pages ──► producer ──► [t0 t1 t2 … t(window-1)] ──► writer (head only, in order) ──► CSV
                          ▲ at most `concurrency` hold the semaphore (fetching)
                          └ at most `window` exist (fetching or done-but-unwritten)
```

- **Back-pressure:** when the window is full, the producer waits for the head, so no further
  pages are requested.
- **Fail-fast:** the first failing task sets an abort event that the writer also waits on.
- **Cleanup:** `finally` cancels and awaits every remaining task.
- **Retries** happen inside `Http.get_json` (ADR 0006), so a record's task holds its concurrency
  slot while it backs off.
- **The concurrency limit** is a resizable `Limiter`. It is either fixed (`run.concurrency`) or
  resized by the AIMD controller (`run.adaptive`, ADR 0007), which reads every HTTP attempt's
  outcome and latency from the transport.
- **Linked resources** go through `Http.get_shared_json`, which adds single-flight and a bounded
  LRU/TTL cache (ADR 0008).
- **Rows are written in batches of 256 on a worker thread.** A slow disk therefore fills the
  window and creates back-pressure. It never blocks the event loop, which would inflate the
  latencies the controller reads as server congestion. A test and a mutant cover this.
- **B0** is the same code with `concurrency = 1, window = 1`.
- **Concurrency mode** is resolved once per run (ADR 0009). An explicit `run.adaptive` wins; in
  auto mode (the default), a fresh tuned setting from `ingestflux tune` for this source gives a
  fixed limit, and otherwise AIMD is used.
- **Incremental reuse** (ADR 0010): the previous generation's `cache.sqlite` is looked up once
  per listing page. A record whose revision, and every dependency's revision, is unchanged takes
  a cache row instead of a fetch. Rows and cache entries for the new generation are written
  together on the writer thread.
- **Pages** come from `adapter.pages()` one after another, or from an ordered, bounded prefetch
  when the adapter's contract allows random access to a pinned snapshot (ADR 0011).

## Data flow and ordering

Rows are written in **source enumeration order**, as they arrive. For a source whose listing order
is stable (a snapshot-verified source), output bytes are deterministic. The reference digest test
relies on this.

## Memory accounting

| Structure | Size | Notes |
|---|---|---|
| Current page of refs | O(page_size) | |
| Pending fetch tasks and their results | O(window) | default window = 4 × concurrency (× `max_concurrency` when adaptive) |
| Writer batch | ≤ 256 rows | |
| Shared-resource cache | ≤ `cache.shared_max_entries` (default 10,000) | in-flight entries ≤ concurrency |
| AIMD event log | ≤ 500 events | further events are only counted |
| One record and its linked resource | O(record) | |
| CSV writer buffer | constant | |
| `Coverage.seen` (ids already seen) | **O(unique records)** | Needed to detect duplicates during a streaming traversal. Roughly 60–100 bytes per id in CPython. A disk-backed or sorted-id alternative is possible if this matters (Phase 4 can reuse the SQLite cache) |
| Latency histograms | constant (200 buckets per request kind) | |
| Verification pass | constant | Streams the staged file |

Measured peak RSS per dataset size is in [BENCHMARKS.md](BENCHMARKS.md).

## Lifecycle of one export

1. Take the output-directory lock (OS lock, so it is released if the process dies).
2. `recover()` removes debris left by interrupted runs: `staging/*`, generations newer than
   `CURRENT`, and `CURRENT.tmp`.
3. Stream pages through the bounded pipeline into `staging/<gen>/records.csv`. Rows are written in
   enumeration order, while the pagination and identity invariants are enforced. The whole fetch
   runs under `run.deadline_s`.
4. `Coverage.finish()` checks completeness and assigns a consistency level
   ([CONSISTENCY_MODEL.md](CONSISTENCY_MODEL.md)).
5. Re-read the staged CSV to check header, row shape and row count (it must equal the processed
   count), and compute SHA-256.
6. Close the previous cache and the new `cache.sqlite` (row count verified from the file,
   SHA-256 and identity recorded). Write `manifest.json` (fsync), rename `staging/<gen>` to `generations/<gen>`, then atomically
   replace `CURRENT`. **The `CURRENT` replace is the only commit point.**
7. Delete committed generations beyond `keep_generations`. This step is best effort.

The guarantees and crash matrix are in [FAILURE_MODEL.md](FAILURE_MODEL.md).
