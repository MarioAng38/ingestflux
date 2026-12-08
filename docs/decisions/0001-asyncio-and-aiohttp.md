# ADR 0001: asyncio and aiohttp as the single execution model

Status: accepted (Phase 0); re-examined with measurements in Phase 2 and kept.

## Problem
Ingesting large paginated APIs means many I/O-bound requests whose concurrency must be bounded,
adjusted at runtime (Phase 3, AIMD), cancellable, and coordinated (single-flight). The project
should have exactly one execution model.

## Constraints
- Cancellation must be reliable: a run that fails strict checks must stop in-flight work promptly.
- Single-flight (Phase 3) needs cheap shared "pending result" objects.
- Must run on Windows and Linux with Python 3.11+ and few dependencies.
- The benchmark simulator must handle thousands of concurrent connections cheaply.

## Alternatives
| Option | For | Against |
|---|---|---|
| Threads + blocking client (`urllib3`/`requests`) | Simple mental model; GIL is not the bottleneck for I/O | A blocking socket read cannot be cancelled, so shutdown needs timeouts. Each in-flight request costs a thread, so the concurrency limit is tied to pool size. Changing the limit at runtime means resizing a pool |
| **asyncio + aiohttp** | Task cancellation; `Semaphore`/`Queue`/`Future` give the bounding, AIMD and single-flight primitives directly; `TaskGroup` (3.11+); one library supplies both the client and the simulator server | Async "colouring" spreads to adapter code. A slow synchronous step (for example CSV writing) blocks the loop, so writes must stay small or be offloaded |
| asyncio + httpx | Friendlier API, HTTP/2 option | Needs a separate server stack (for example starlette and uvicorn) for the simulator, so more dependencies. HTTP/2 is irrelevant to the target APIs |
| trio / anyio | Strong structured concurrency | Smaller ecosystem. anyio adds an abstraction layer for one backend |

## Decision
asyncio with one pooled `aiohttp.ClientSession` per run. aiohttp also implements the simulator
server. The sequential baseline (B0) is this same engine with one request in flight, not a
separate script.

## Tradeoffs and failure modes
- CPU-bound work (JSON parsing, CSV formatting) runs on the event-loop thread. At high request
  rates the client becomes CPU-bound on one core, and this will appear in benchmarks as a ceiling.
  Offloading to a process pool is a possible later measure, not a default.
- aiohttp is a large dependency (about 9 transitive packages, all permissively licensed; see
  SOURCES.md).

## Evidence
- Phase 1: the baseline runs correctly on Windows with Python 3.13 and 3.14 (test suite and
  benchmark).
- Phase 2 spike (`benchmarks/spike_threads_vs_asyncio.py`; BENCHMARKS.md section 7): same
  2,000-GET workload, thread pool + `http.client` keep-alive vs asyncio + aiohttp, at concurrency
  1, 16 and 64, with 0 and 10 ms latency.
  - **Wall time is within about 10% everywhere.** Threads are faster when sequential; asyncio is
    faster at 16–64 with no latency.
  - asyncio uses 25–40% less client CPU at concurrency ≥ 16.
  - Performance therefore does **not** decide this ADR. The decision rests on cancellation
    (measured: a mid-window failure stops the run while other fetches are blocked, with no
    surviving tasks; see `tests/concurrency/test_pipeline.py`) and on the primitives Phase 3 needs.
  - Not tested: a thread pool with a third-party pooled client such as urllib3, and very high
    concurrency (> 64), where thread stack memory would matter.
