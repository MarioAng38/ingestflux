# Roadmap, test strategy and open assumptions

## Phases

| Phase | Scope | Status |
|---|---|---|
| 0 | Workspace isolation, public research, architecture, threat/consistency/failure models, ADRs | done |
| 1 | Simulator, seeded generator, reference export, sequential engine, CSV, strict validation, generation publication, crash matrix, B0 benchmark | done |
| 2 | Ordered bounded task window (ADR 0005), bounded retries with budget, Retry-After and run deadline (ADR 0006), in-flight/window/scheduler telemetry, B1 sweeps, thread-pool spike | done |
| 3 | AIMD controller (signals: 429/5xx, latency trend vs. baseline; excluding writer back-pressure), single-flight for linked resources, bounded LRU+TTL resource cache, B2/B3 + ablations | done (+ slow start, request pacing; ADRs 0007/0008) |
| 3b | Concurrency auto mode + `ingestflux tune` discovery, AIMD cut factor 0.7 (owner decisions 2026-12-05) | done (ADR 0009) |
| 4 | Parallel pagination by contract, bounded traversal restart, SQLite incremental cache inside generations, change/insert/delete/linked-resource scenarios, B4–B6 | done (ADRs 0010, 0011) |
| 4b | Wire format toggle (json / json-gzip / grpc), discovery stage 2, simulator gRPC + bandwidth link (owner request 2026-12-05) | done (ADR 0012) |
| 5 (next) | GitHub issues adapter (serial, budgeted, conditional requests); RQM Reportable-API adapter on synthetic Atom fixtures (defusedxml or equivalent) | |
| 6 | Property tests (Hypothesis), targeted mutation testing, resource-exhaustion and security tests | |
| 7 | Final benchmark matrix, charts | |
| 8 | README, CI hardening, release checklist, interview-prep document | |

## Test strategy

| Layer | Tool / approach | Rule |
|---|---|---|
| Unit | pytest | pure logic: config, CSV cells, histogram, coverage invariants (scripted adapter) |
| Integration | pytest + real simulator over real loopback HTTP | never mock the behaviour under test. Correctness = digest equality with the independent reference. Request counts = simulator ground truth |
| Fault injection | simulator fault switches; `INGESTFLUX_TEST_CRASH_AT` real crashes in a child process | every failure must keep the previous generation byte for byte |
| Concurrency (Phase 2+) | barriers/events, not sleeps | |
| Property (Phase 6) | Hypothesis | pagination boundaries, CSV round trip, mutation sequences |
| Mutation (Phase 6) | targeted hand mutations + script | each safety mechanism must have a test that fails without it. Phase 1 spot check (`tests/mutation/run_spot_check.py`): the first run killed 14/16 mutants. The two survivors (staged row-count check; streaming body cap behind the Content-Length pre-check) exposed test gaps. Tests were added, and the result is now 16/16. Phase 2 added 11 scheduling and retry mutants. The first run killed 10/11: **removing the fail-fast abort survived**, because the producer's own error check masked it. A test that fails a record only after the pipeline has stalled now kills it, so the result is **27/27**. One mutant (no cancellation on exit) is detected only by the suite hanging (300 s runner timeout), not by an assertion. **Phase 3** added 20 mutants for sharing, AIMD, pacing and the budget floor, for a total of **47**:
  - The subset run first missed one: *abandoned flight stays joinable*, because the cancellation gap was untested.
  - The full run then missed *writer on the event loop*. After the detector redesign, a uniformly slow writer was no longer misread, so the test had to model a disk degrading mid-run.
  - Both got stronger tests, and every mutant has since been caught by a direct run (the full run plus targeted re-runs of the fixed ones): **47/47**.
  - Two mutants (no cancellation on exit, no run deadline) are still caught only because the suite hangs.
  - **Tuning + Phase 4** added 11 mutants: tuning selection, ladder and staleness; cache revision, dependency, checksum, identity and unverifiable rules; the self-reported row count; restart counter reset; reader still open at commit. Two gaps were closed with tests *before* the run: unverifiable dependencies, and a lossy cache writer. That test also exposed a real defect: the row count was self-reported.
  - **One full run of all 58: 58/58 killed.**
  - **Wire formats** added 7 mutants: gzip never requested, gzip output uncapped, unsupported encoding accepted, gRPC retrying NOT_FOUND, gRPC plaintext off-loopback, cache identity ignoring the wire family, and tune ignoring bytes. Two older mutants were re-targeted after the transport refactor. **One full run of 65: 65/65 killed** (the same two by hang).
  - A full-suite flake (about 1 in 7 runs) in the slow-writer test showed that counting AIMD cuts was a marginal oracle: by design a level shift costs one cut, which noise can also cause. The test now asserts the real invariant, that request latency (p90) is not polluted by a slow disk. It is stable in 6/6 full-suite runs and 8/8 isolated runs, and *writer on the event loop* is still killed. |

## Open assumptions and questions

1. **Package name. Resolved on 2026-12-08.** The working name `hyperfetch` was taken on PyPI (an
   unrelated 2023 RL tool), and "Hyper Fetch" is a well-known TypeScript project. The project was
   renamed to **IngestFlux**: package and import name `ingestflux`, CLI `ingestflux` and
   `ingestflux-sim`, environment prefix `INGESTFLUX_`. When checked, the name was free on PyPI,
   on npm and as a GitHub repository name, and returned no web results. That is not a trademark
   search.
2. **License.** Not applied. Brief comparison: *MIT* is shortest and most familiar. *Apache-2.0*
   adds an explicit patent grant and NOTICE handling, which suits infrastructure that companies may
   embed. Both are compatible with the dependency closure. Recommendation: Apache-2.0, pending your
   decision and the IP review.
3. **RQM live verification.** Requires an environment you are authorized to use. Without one,
   the adapter stops at verification level 3.
4. **Output path convenience.** (unchanged) Consumers resolve `CURRENT`. Is a stable `latest.csv` copy wanted?
   (It would be a second, non-atomic view; ADR 0002.)
5. **Partial mode.** Proposed for Phase 4, written to a separate `partial/` area that is never
   promoted to `CURRENT`.
