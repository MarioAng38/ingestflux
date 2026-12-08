# ADR 0008: Single-flight deduplication and a bounded in-run cache for linked resources

Status: accepted, implemented (Phase 3).

## Problem
Many records link to the same few resources: in the benchmark dataset, 1,000 records reference
48 distinct owners. Without sharing, every record re-fetches its owner, so half of all requests
are redundant. With concurrency there is a second waste: several records may request the *same*
resource **at the same moment**, before any cache has an entry.

## Decision (`ingestflux/sharing.py`, `Http.get_shared_json`)
There are two mechanisms, each switchable for ablation:

| Mechanism | Removes | Switch |
|---|---|---|
| **Single-flight** | concurrent duplicate requests (all waiters share one in-flight request) | `cache.single_flight` |
| **Completed-response cache** | repeat requests after completion (LRU `cache.shared_max_entries`, TTL `cache.shared_ttl_s`) | `cache.shared_max_entries = 0` |

Both are distinct from the *persistent* incremental record cache (Phase 4), which has different
correctness requirements: it lives across runs and must be tied to generations.

**Cache identity** is `(origin, exact URL, scope)`. `scope` is a SHA-256 fingerprint of every
session header: Authorization, Accept, API-version and so on, which covers both authentication
scope and representation. Header values themselves are never stored. Query strings are part of
the URL and are deliberately **not** normalised: two URLs that differ only in parameter order are
treated as different resources. That costs a missed share at worst, which is safe.

**Semantics** (each item has a test in `tests/unit/test_sharing.py`):
- The upstream request runs in its own task. Waiters `await shield(task)`, so a cancelled leader
  or follower stops waiting without cancelling work that others still need.
- A reference count cancels the request when the **last** waiter leaves. The flight is removed
  from the table *at that moment*, so a lookup in the gap before the task processes its
  cancellation starts a new request instead of inheriting a `CancelledError`. A mutation run
  found that this gap was untested; it now has its own test.
- Failures are raised to every current waiter and **never cached**. The next lookup tries again,
  and the transport's own retries apply within each attempt.
- Every caller receives a `deepcopy`, so one record's adapter code cannot alter what other records
  or the cache see. This guards against in-process cache poisoning, at the cost of about 10 µs
  per small object.
- An LRU eviction never affects an in-flight request, because in-flight and completed entries are
  separate tables.
- The TTL is checked on read. Expired entries are refetched.
- `aclose()` cancels all in-flight shared requests. The engine calls it on every exit path,
  before the HTTP session closes.

## Consistency consequence
Within one run, a cached linked resource reflects its state when it was **first fetched**, not
when each referencing record was fetched. This was already true of an unpinned linked resource
(CONSISTENCY_MODEL.md). The TTL bounds the staleness, with a default of 300 s. Version-aware
revalidation, where a record states the revision of the resource it links to, belongs to the
Phase 4 cache-dependency work.

## Alternatives
- *`functools.lru_cache` / `async-lru`:* no single-flight with cancellation semantics, no TTL,
  and the standard-library version caches coroutine objects, not results.
- *Caching failures briefly (negative caching):* reduces load against a broken resource, but in
  strict mode the first failure already fails the run. Not needed now.
- *A cache shared across runs:* that is the Phase 4 persistent cache, keyed by generation.

## Evidence
- `test_single_flight_verified_by_server_counts`: with the cache off and 32 concurrent records,
  the **simulator** counted exactly one GET per distinct resource. This is gate G09.
- `test_sharing_modes_change_requests_not_output`: all four on/off combinations produce
  byte-identical output and reconcile request counts with the simulator.
- `test_cache_identity_separates_auth_scopes`: two credentials and one URL give two upstream
  requests, while the same credential again is a hit.
- Mutants killed: single-flight disabled, scope dropped from the key, any waiter cancelling shared
  work, abandoned flight still joinable, shared mutable results, TTL ignored, LRU not touched.
- Benchmarks: see BENCHMARKS.md, Phase 3 experiment A.
