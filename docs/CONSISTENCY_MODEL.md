# Source consistency model

Pagination is a consistency problem, not just a loop. If the remote dataset changes between page
requests, a client can skip or repeat records without any error being raised. IngestFlux
therefore records **what it can actually establish** about every export.

## Levels (recorded as `consistency` in each manifest)

| Level | Meaning | Required evidence |
|---|---|---|
| `snapshot_verified` | The listing came from a single dataset version identified by a token, and was fully covered | The adapter's **contract** declares snapshot tokens (`snapshot_tokens = True`). Every page carried the same token. Page numbers were contiguous from 1. There were no duplicate ids. Unique ids equal the declared total. Each detail's revision equals its listing revision |
| `best_effort` | Traversal finished and no anomaly was detected, but the source does not guarantee stability | All checks that the source makes possible passed |

A token that is merely *observed* in responses does not raise the level. Only the adapter's
declared contract can, and a unit test covers this (`test_engine_reports_best_effort_without_snapshot_contract`).
Page-count or record-count reconciliation alone never implies `snapshot_verified`.

*(planned)* `partial`: an explicitly requested non-strict export with failures. It will never be
published as the canonical generation (ADR to follow in Phase 4).

## What the synthetic source guarantees

The simulator embeds the snapshot token in every `next` link and returns **410** if the snapshot
has moved on. The adapter turns this into an `IntegrityError`. The engine also compares tokens on
every page, so the guarantee is checked on both sides.

Linked resources (`/resources/{id}`) are **not** snapshot-pinned. Their values are "as of fetch
time". A `snapshot_verified` export guarantees the *record set and record revisions*. It does not
guarantee a point-in-time view of linked resources. This matters for the Phase 4 cache policy.

With the shared cache (ADR 0008), a linked resource reflects its state when it was **first
fetched in this run** and stays in use for at most `cache.shared_ttl_s`. It does not reflect the
moment each referencing record was fetched. Set `cache.shared_max_entries = 0` to fetch on every
reference, while still deduplicating concurrent lookups.

## Anomalies and strict-mode behaviour (strict mode only, so far)

| Anomaly | Detection | Result |
|---|---|---|
| Snapshot token changes, or 410 on a pinned link | token comparison / HTTP 410 | fail, previous generation kept |
| Page number gap or repeat | contiguous page check | fail |
| Duplicate record id (for example, offset drift after an insertion) | `seen` set | fail on first duplicate |
| Missing records | unique count ≠ declared total | fail |
| Declared total changes | comparison per page | fail |
| Detail revision ≠ listing revision | per-record check | fail |
| More than `source.max_pages` pages | counter | fail (guards against a hostile `next` loop) |

All of these are tested: `tests/unit/test_units.py::test_engine_rejects_inconsistent_sources`
uses a scripted adapter, and `tests/integration/test_export.py` triggers them through simulator
faults over real HTTP.

## Limits of these checks

- With no declared total and no snapshot token (GitHub, for example), an insertion that shifts
  pages can cause a silent **omission** with no duplicate. Only a duplicate (the opposite shift)
  is detectable. That export is reported as `best_effort`. This is a limit of the source, and
  a sequential retry does not fix it.
- The internal equation `discovered = unique + duplicates` and `processed = published` checks
  IngestFlux's own accounting. It does **not** prove that the remote API returned every record.
  Only the controlled simulator, compared against the independent reference export, proves
  completeness.
- Parallel pagination is enabled only when the source contract declares both random page access
  and snapshot pinning (ADR 0011). Neither a `next` link nor a `last` link implies either
  property. Prefetched pages are pinned to page 1's token and pass the same checks.
- If the snapshot expires mid-run, the partial traversal is discarded and restarted from page 1,
  at most `source.max_restarts` times. The result keeps the level its final traversal earned.
- **Incremental reuse** relies on the source's revision markers: a reused row is current only if
  content never changes without a revision change, for both records and linked resources
  (ADR 0010).
