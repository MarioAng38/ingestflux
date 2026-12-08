# ADR 0009: Concurrency mode toggle and discovery (`ingestflux tune`)

Status: accepted, implemented (Phase 3 follow-up; owner decision 2026-12-05).

## Problem
Phase 3 measured that a well-tuned fixed concurrency beats AIMD by 5–34%, but only if someone
knows the right value. AIMD is insurance for when nobody does. The owner decided:
- if a well-tuned fixed setting exists, use it; otherwise AIMD is on by default;
- the AIMD cut factor is 0.7;
- add a discovery mode that tries several concurrency values in short smoke runs and saves the
  most efficient one.

## Decision
**Mode resolution** (`engine.resolve_concurrency`). Every manifest records the decision in
`concurrency.decision`.

| `run.adaptive` | Result |
|---|---|
| `true` | AIMD, starting at `run.concurrency` |
| `false` | fixed at `run.concurrency` |
| unset or `"auto"` (default) | a fixed tuned setting for **this source** if one exists and is younger than `run.tuning_max_age_s` (7 days), capped by `run.max_concurrency`; otherwise AIMD |

**Discovery** (`ingestflux tune`, `tuning.py`):
1. Run non-publishing trials up a ladder (1, 2, 4, …, up to `max_concurrency`). Each trial
   fetches and serialises the first `max(sample, 8 × concurrency)` records, through the same
   engine, retry policy and sharing settings as a real export. A trial never touches the output
   directory.
2. **Accept** a candidate only if it had no failures and retries on at most 1% of requests.
3. **Stop climbing** at the first unacceptable candidate, or when a step gains less than 5%.
4. **Choose** the smallest acceptable concurrency within 5% of the best throughput: the
   cheapest setting that is nearly as fast, which also leaves headroom on the server.
5. Save the result to `<output.directory>/tuning.json`, keyed by source (adapter plus redacted
   base URL, never credentials), and written atomically. A malformed, stale or mismatched entry
   is ignored, and auto mode then falls back to AIMD.

## Results
Source: `benchmarks/run_tuning.py`, `benchmarks/results/phase3-T*.json`. 1,000 records, 10 ms
latency, sharing off. Exports at the tuned setting and with AIMD (cut factor 0.7) were
interleaved, 3 runs each, and all matched the reference.

| Scenario | Chosen | Tuning cost | Tuned export | AIMD export |
|---|---:|---|---:|---:|
| Unconstrained | 64 | 20.4 s, 7,088 requests | 0.440 s | 0.479 s |
| Capacity 8, rejecting | 8 | 20.9 s, 4,072 requests (62 rejected) | **3.05 s** | 3.92 s |
| Capacity 8, queueing | 8 | 20.0 s, 4,010 requests | 2.99 s | 3.04 s |
| 600 requests/s rate limit | 4 | 19.9 s, 3,212 requests | **6.01 s** | 8.81 s |
| CPU-bound, 10k, 0 ms | 8 | 1.1 s, 4,010 requests | 2.77 s | **2.44 s** |

## Tradeoffs and limitations
- **Discovery is expensive.** Each tune costs about 3–7 runs' worth of requests on a
  1,000-record dataset: the slow low-concurrency trials dominate. It pays off only when the same
  source is exported repeatedly. It must **not** be pointed at a public API; the CLI help says so.
- **The choice is only as good as the trials.** In the CPU-bound case, short noisy trials stopped
  the ladder at 8 because the step to 16 gained less than 5%. The full-size export then ran
  slower than AIMD. Trials measure startup-heavy short runs, not steady state.
- **A tuned setting can go stale.** The server's capacity may change. The age limit bounds this.
  If the capacity drops, a stale fixed setting behaves like the Phase 2 over-concurrency case:
  the run fails and the previous output is kept, until the next tune or the age limit expires.
- The tuned value is per source, not per time of day or per credential.

## Alternatives
- *Always AIMD:* simpler, but measurably slower whenever the capacity is knowable.
- *Choose the fastest candidate:* often a value far beyond the knee that buys about 1% and
  loads the server more. Rejected in favour of the cheapest setting within 5% of the best.
- *Online tuning during the real export:* that is what AIMD already is.

## Evidence
- `tests/unit/test_tuning.py`: the selection rule, both ladder stopping rules, sample scaling,
  persistence (freshness, other source, corruption, atomic write) and mode resolution
  (explicit settings win; the tuned value is capped).
- `tests/integration/test_tune_command.py`: against the simulator, tuning finds the capacity
  (4–8 when the capacity is 8) and climbs while concurrency pays. Auto mode then exports at the
  tuned value. Trials never publish. Nothing is saved if no candidate is acceptable (exit code 3).
- Mutants killed: choosing the fastest instead of the cheapest, ignoring unacceptable
  candidates, and using a stale setting.
