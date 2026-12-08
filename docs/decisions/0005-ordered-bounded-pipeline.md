# ADR 0005: Ordered sliding window of tasks for bounded concurrent fetching

Status: accepted, implemented (Phase 2).

## Problem
Fetch records concurrently while:
- keeping output byte-identical to the sequential baseline (enumeration order);
- bounding memory and in-flight work regardless of dataset size;
- propagating back-pressure from slow output to the source;
- stopping promptly and cleanly on the first failure or on cancellation.

## Constraints
Single asyncio event loop (ADR 0001). Strict mode: one failure fails the run. Output files must
stay deterministic so that digests can be compared.

## Alternatives
| Option | Assessment |
|---|---|
| N worker tasks + bounded `asyncio.Queue` in + reorder dict out | The textbook shape, but it needs three structures (input queue, workers, reorder buffer keyed by sequence number) plus their own bound on the reorder buffer. If that bound is missing, a slow head record lets the dict grow without limit |
| `asyncio.gather` per page | Simple, but each page boundary is a barrier, so the slowest record of every page stalls everything. The bound is tied to page size, which the source dictates |
| Unordered writes + sort afterwards | Holds or spills the whole dataset to restore order. O(dataset) |
| **Ordered deque of tasks + semaphore** | One structure. The semaphore caps *fetching* (concurrency). The deque length caps fetching + finished-but-unwritten (window). Order is the deque order |

## Decision
`engine._pipeline`:
- The producer appends one task per record reference. Before appending, it writes from the head
  until `len(pending) < window`. This blocking is the back-pressure: no new pages are requested
  while the window is full.
- Each task acquires `Semaphore(concurrency)` around `adapter.fetch`.
- The first exception in any task sets an `abort` event. The writer waits on
  `FIRST_COMPLETED(head, abort)`, so a failure deep in the window stops the run immediately instead
  of waiting until that record reaches the head.
- `finally` cancels every pending task and awaits them all. No task outlives `export()`, whether
  it ends by success, failure, deadline or external cancellation.
- The connection pool limit is `concurrency + 1` (one slot for pagination).
- Default window is `4 × concurrency`.
- **B0** is the same code with `concurrency = 1, window = 1`.

## Tradeoffs and failure modes
- **Head-of-line blocking:** a slow head record stalls output, and once the window fills, it
  stalls fetching too. That is the price of ordered output with bounded memory. The
  `reorder_wait` timer measures it. A larger window absorbs more variance at the cost of memory.
- One asyncio task per record: about 1–2 KB and a few µs each. This is bounded by the window, not
  the dataset.
- Only one page request is in flight at a time. Pagination is not parallel (Phase 4, by contract
  only).
- The sink write is synchronous on the event loop. A slow disk therefore stalls the loop and
  shows up as reduced throughput, not as remote congestion. The Phase 3 controller must not treat
  it as a congestion signal; separate timers keep the two distinguishable.

## Evidence
`tests/concurrency/test_pipeline.py`, all deterministic, using events and `sleep(0)` rather than
wall-clock sleeps:
- the output order equals enumeration order under random completion;
- peak concurrency equals the limit exactly and never exceeds it;
- with the head blocked, **exactly `window`** records start;
- a mid-window failure aborts within the guard while other fetches hang forever, leaving no
  surviving tasks;
- external cancellation leaves no tasks and no staging;
- the deadline is enforced.

Over real HTTP, server-observed peak in-flight is ≤ concurrency + 1 and > 1 when concurrency > 1
(`test_concurrent_export.py`). Mutants that remove the window bound, the semaphore, the abort or
the cancellation are all killed (ROADMAP.md). For throughput, see BENCHMARKS.md.
