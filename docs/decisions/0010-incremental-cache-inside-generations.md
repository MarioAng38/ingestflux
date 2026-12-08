# ADR 0010: Persistent incremental cache stored inside each generation

Status: accepted, implemented (Phase 4).

## Problem
Repeat exports of a mostly unchanged dataset re-fetch every record. Reusing unchanged records
across runs is the largest available saving, and also the riskiest optimisation:
- a stale cache publishes stale data;
- a cache from one generation combined with output from another publishes an inconsistent mix;
- a corrupted or incompatible cache publishes garbage.

## Constraints
- **G14:** an incompatible or corrupted cache must never silently corrupt output.
- **G19:** output and cache must always belong to the same generation.
- **Crash safety:** the same guarantees as publication (ADR 0002).
- A record's own revision does **not** cover the linked resources its row was built from.

## Alternatives
| Option | Assessment |
|---|---|
| One long-lived `cache.sqlite` beside the generations, updated in place | Needs a cross-file transaction with `CURRENT`. Tagging rows by generation and garbage-collecting after commit is possible, but every crash point then needs its own recovery rule |
| A cache keyed by generation id, with rows promoted after commit | Workable, but it adds a second state machine next to publication |
| **The cache file inside the generation directory** | Written in staging next to `records.csv`, recorded in the manifest (SHA-256, identity), and published by the **same** `CURRENT` replace. Output and cache cannot diverge by construction, and crash recovery is unchanged |

## Decision (`incremental.py`, `engine._pipeline`)
`generations/<gen>/cache.sqlite` holds `records(id, revision, row JSON, dependency revisions
JSON)` and a `meta` table with the identity fingerprint. A run that starts reads the **previous
committed** generation's cache only if:
1. its manifest has a cache entry;
2. the identity fingerprint matches. The identity covers cache format, source, adapter name,
   adapter mapping `version`, output columns and the formula-escape setting. Otherwise the run is
   cold: "incompatible".
3. the file's SHA-256 equals the manifest's. Otherwise cold: "corrupt", and the file is ignored,
   never repaired;
4. SQLite opens it read-only and its meta table agrees.

For each listed record, it is reused if:
- its listing revision equals the cached one, **and**
- every dependency (each linked resource the row was built from, with its revision) still has
  the same revision.

Dependencies are revalidated through `adapter.revalidate()`. That goes through the run's
single-flight shared cache, so each distinct resource costs at most one request per run. Rows
with dependencies but no `revalidate` capability are **not** reused (`cache_unverifiable`).
Everything else is fetched normally.

Every processed row, reused or fetched, is written to the new generation's cache in the same
writer-thread batch as the CSV row. Before commit, the cache's row count is **counted from the
file**, not self-reported (a lossy-writer test found this), and must equal the processed count.

## Linked-resource freshness policy
**Version-aware revalidation, every run.** Alternatives were:
- *time-bounded freshness*: skip revalidation for N hours, which is cheaper but can publish a
  stale owner name;
- *conservative bypass*: never reuse rows that have dependencies, which is safe but gives up
  most of the benefit.

Revalidation costs one GET per distinct resource (49 for 10k records here), which is small, and
it is exact for every resource that exposes a revision.

## Guarantees and residual risks
- A reused row equals what a fresh fetch would produce **if** the source's revision markers are
  honest: a record's content changes only together with its revision, and the same holds for a
  resource. A source that changes content without bumping its revision defeats any revision-based
  cache. That is a property of the source, and it must be stated per adapter.
- Deleted records disappear automatically: the new cache contains only records listed in this
  run. Inserted records are cache misses.
- Memory: lookups are batched per page (`IN (...)`, 500 ids). The previous cache is never loaded
  whole.
- Disk: each retained generation carries its own cache, roughly the size of its CSV.
- Windows: the previous cache file is closed **before** commit, because retention cleanup cannot
  delete an open file. Crash tests found this.

## Evidence
`tests/integration/test_incremental.py` checks each case against the simulator's counters and the
mutation-aware reference:
- an unchanged warm run reuses 100% and sends zero detail requests;
- changes, inserts and deletes are refetched exactly, and the output equals both the reference
  and a fresh cold export;
- linked-resource changes without any parent revision change refetch exactly the dependent
  records;
- a single flipped byte gives a cold run (and `validate` fails);
- a cache copied from another generation is rejected;
- an incompatible mapping version or output setting gives a cold run;
- a failed warm run leaves the previous output and cache byte-identical, and they stay reusable;
- unverifiable dependencies are not reused;
- a lossy cache writer fails the run.

The crash matrix covers the cache with no extra code, because it lives in staging. Benchmarks:
BENCHMARKS.md, Phase 4.
