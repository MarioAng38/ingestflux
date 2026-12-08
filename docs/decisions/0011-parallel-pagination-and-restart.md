# ADR 0011: Parallel pagination only by contract; bounded traversal restart

Status: accepted, implemented (Phase 4).

## Problem
1. Once records are reused from the cache, **listing pages become the critical path** of a warm
   run. Fetching pages one after another leaves the client idle.
2. A source snapshot can expire mid-traversal. Strict mode then fails even though a fresh
   traversal would probably succeed.

## Decision: parallel pagination
`source.parallel_pages = k > 1` prefetches up to k pages ahead, **in order**, all pinned to page
1's snapshot token. It is enabled only if the adapter's **contract** declares all of:
- `random_page_access = True`;
- `snapshot_tokens = True`;
- a `fetch_page(http, n, snapshot)` method.

Otherwise pagination stays sequential, whatever the configuration says. As ADR 0004 already
noted, a `next` link proves neither property. The usual validation still applies to every page:
contiguous page numbers, a constant token, a constant total, duplicate detection and the final
count. Memory stays bounded (k pages plus the record window). The connection pool is sized
`concurrency ceiling + parallel_pages`.

## Decision: bounded traversal restart
A `SnapshotExpired` error is raised either by a 410 on a pinned link or by the engine's own
token comparison. It discards the **whole** partial traversal: staged CSV, staged cache and
traversal counters. The traversal then restarts from page 1, at most `source.max_restarts` times
(default 1, maximum 5). HTTP counters are not reset, because those requests really happened and
must still reconcile with the server. A sequential fallback is **not** offered, because it would
not repair an inconsistent source (ADR 0004). Other integrity failures are never retried.

## Evidence
- `test_parallel_pagination_is_equivalent`: byte-identical output, exactly 10 list requests for
  10 pages, `pages_inflight` > 1, and still `snapshot_verified`.
- `test_parallel_pagination_restarts_on_snapshot_change` and
  `test_snapshot_change_recovers_with_bounded_restart`: one restart, then a complete, correct
  export with reconciled requests.
- The previous failure test still fails with `max_restarts = 0`.
- Mutant killed: traversal counters not reset on restart. Un-pinning prefetched pages from the
  snapshot is an equivalent mutant, because the engine's token check still detects the change.
  That is defence in depth, and it is noted rather than counted as a gap.
- Benchmarks: the warm-run pagination ablation in BENCHMARKS.md, Phase 4.
