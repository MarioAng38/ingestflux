# ADR 0004: Explicit consistency levels; pagination parallelism only by contract

Status: accepted (Phase 0); levels implemented in Phase 1, parallel pagination planned for Phase 4.

## Problem
Paginated sources can change during traversal. Exporters often report "done" without being able
to say whether the result is complete. IngestFlux must say what it knows.

## Decision
1. Each manifest records a consistency level (`snapshot_verified` or `best_effort`) derived from
   the adapter's **declared** contract plus checks at runtime (CONSISTENCY_MODEL.md). Observing a
   token is never enough.
2. Strict mode (the only mode so far) fails on any detected anomaly: token change, page gap,
   duplicate id, count mismatch, or revision skew between listing and detail.
3. Output order is the source enumeration order. It is deterministic for snapshot-verified
   sources. Concurrent fetching preserves it through the ordered task window of ADR 0005
   (implemented in Phase 2, digest-identical to B0).
4. Pages are fetched in parallel only if the adapter declares random page access **and** snapshot
   pinning. A `next` or `last` link proves neither.

## Alternatives
- *Fetch everything, then sort by id:* deterministic for any source, but needs O(dataset) buffering
  or an external sort. Rejected as the default, and kept in mind for sources with unstable order.
- *Retry the whole traversal on drift:* hides the problem for best-effort sources. Retries (Phase 4)
  will be bounded, and the result keeps its level.

## Failure modes
- A best-effort source can omit records silently when an insertion shifts pages. This is detectable
  only with a declared total. It is documented, not hidden.
- Strict mode with a busy source may never succeed. A bounded traversal-restart policy is planned
  for Phase 4.

## Evidence
Unit tests for each anomaly use a scripted adapter. Integration tests trigger snapshot change
(410) and offset drift (duplicates) over real HTTP.
