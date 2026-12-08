# ADR 0007: AIMD adaptive concurrency, with client-side pacing for rate limits

Status: accepted, implemented (Phase 3). Three iterations; each was measured, and the defects that
led to the next iteration are recorded below.

## Problem
Phase 2 measured that a fixed concurrency against a capacity-limited server that rejects excess
load is either slow (concurrency 4: 6.0 s) or fails (concurrency 64: 0 of 3 runs). The right value
differs per server and can change during a run. The client should find it.

## Design (`ingestflux/control.py`; enabled with `run.adaptive = true`)
- **`Limiter`:** a semaphore that can be resized while permits are held. Lowering the limit
  revokes nothing; new permits are granted while `active < limit`, in FIFO order. `pause(s)`
  holds back new grants.
- **`AimdController.observe()`:** runs on every HTTP attempt, through the transport's observer
  hook. Cancelled requests are never reported, so they don't count as congestion.
  - **Multiplicative decrease** (`decrease_factor`, default **0.7** since the 2026-12-05 owner
    decision; it was 0.5) is triggered by:
    - 429, 5xx or a timeout;
    - **latency growth**: the short-term EWMA of one request kind exceeds `latency_tolerance` ×
      that kind's *reference*.
  - **One cut per congestion event:** a signal from a request sent before the last cut, or within
    one smoothed round-trip after it, is ignored (`aimd_same_event_ignored`).
  - **Slow start, then additive increase:** the limit grows by +1 per success (doubling each
    round) until the first congestion event, then by +1/limit per success. Growth happens only
    while the limiter is **saturated** (active + waiting ≥ limit), and only from requests sent after
    the last cut.
  - **Bounds:** the limit always stays within `[min_concurrency, max_concurrency]`. The maximum is
    where provider limits go, and they override any increase.
  - **Retry-After:** pauses *all* new requests, not just the throttled one.
  - **Explanations:** every change is recorded as `{t, event, from, to, why}`, at most 500 events,
    and written to the manifest under `concurrency`.
- **The latency reference** is the lowest long-term EWMA (α 0.01) seen since the last
  latency-triggered cut, with a bias-corrected warm-up. When a latency cut happens, the current
  level becomes the new reference. There is also an absolute floor (`latency_floor_s`, 1 ms).
- **`http.max_requests_per_s`:** client-side pacing for *rate* limits (see "What AIMD cannot do").

This is application-level control. It borrows TCP's AIMD shape and its "one reduction per window"
rule, but it sees HTTP outcomes rather than packets, and it claims none of TCP's fairness or
convergence properties.

## Iterations: what failed and why (raw files are kept in `benchmarks/results/*.v1-*`, `*.v2-*`)
| Version | Defect found | Evidence | Fix |
|---|---|---|---|
| v0 | The latency baseline was the *minimum* latency, so stationary jitter looked like permanent congestion and drove the limit towards 1 | slow-writer test failed with 13 cuts; the cause was timer jitter in the in-process simulator, not the writer | compare EWMAs (unit test: 50/50 jitter seeds give no cut) |
| v1 | No slow start: reaching 64 from 4 took about 60 rounds | unconstrained: 0.781 s vs 0.452 s for fixed 64 | slow start |
| v1 | Several cuts per event (5 → 2 → 1 within 0.5 ms): retries of already-admitted records go out right after a cut | event log | one-RTT grace |
| v1 | The short-vs-long latency comparison followed gradual queue growth and never fired | queue scenario: limit 62, p50 64 ms | reference = running minimum of the long-term EWMA (unit test: 50/50 noisy ramps detected) |
| v2 | The retry budget floor of 10 failed runs on a *single* burst at concurrency > 10 | 600 requests/s rate limit: 0 of 3 runs | budget floor ≥ concurrency ceiling + 1 (ADR 0006 revision) |

## Results (BENCHMARKS.md, Phase 3 experiment B; 1,000 records, 10 ms latency, sharing off)
| Scenario | Best fixed setting (oracle) | Fixed setting too high | AIMD 0.5 (start 4, max 64) |
|---|---|---|---|
| Unconstrained | 0.452 s (64) | n/a | **0.476 s** (+5%) |
| Capacity 8, rejects with 503 | 3.13 s (8) | 16: 7.16 s; 64: **0 of 3** | 4.21 s; with cut factor 0.7: **3.64 s** |
| Capacity 32 → 8 mid-run | 3.13 s (8) | 32: **0 of 3** | 4.30 s |
| Capacity 8, queueing | 2.98 s (8), detail p50 11.6 ms | 64: 3.06 s, p50 104 ms | 3.06 s, p50 64 ms (settled at 33) |
| 600 requests/s rate limit | 6.05 s (4); paced at 550: **3.69 s** | 16: 14.7 s; 64: **0 of 3** | 10.3 s (9.1–13.6) |
| Jitter (10 + U[0,20] ms) | 0.754 s (64) | n/a | 0.820 s (+9%) |
| CPU-bound, 10k records | 2.56 s (16) | n/a | 2.50 s |

## Where it helps, and where it does not
- **It helps when the right setting is unknown or changes during the run.** In every scenario
  where a fixed setting failed outright, AIMD finished correctly. Without a limit it got within
  5–9% of the best fixed setting.
- **It does not beat a well-tuned fixed setting.** Against a server that rejects, the sawtooth
  overshoots and backs off, costing 16% (cut factor 0.7) to 34% (0.5) relative to the oracle.
  0.7 performed better in this scenario, but 0.5 stays the default until it is tested on more
  workloads.
- **Queueing servers are only partly controlled.** Latency drops from 104 ms to 64 ms, but the
  limit still settles at 4× capacity, because the latency signal needs 2× growth to fire. A
  tighter tolerance would trade this against false cuts under jitter.

## What AIMD cannot do: rate limits below one request at a time
With 2 ms latency, even a limit of 1 sends about 370 requests/s. Against a 300 requests/s
limit, AIMD sits at 1, keeps receiving 429s (about 17%), and the retry budget stops it (0 of 3
runs). Fixed concurrency 4 limps through in 52.8 s. **Pacing** at 280 requests/s finishes in
7.35 s with no 429s. Concurrency limits how many requests are *in flight*; a rate limit caps
requests *per second*. Provider rate limits therefore belong in `http.max_requests_per_s`, set
from the provider's published limit. The GitHub adapter will do this. A rate-based adaptive
controller is possible future work, not claimed here.

## Interaction with other mechanisms
- **A hard rejecting capacity can still fail a strict run.** AIMD keeps probing the capacity, so
  occasionally one request loses the race on every attempt. With 4 attempts and 300 records this
  was measured at about 2 failures in 80 runs. Raising `http.max_attempts`, or using a tuned fixed
  setting (ADR 0009), avoids it. The previous output is preserved either way.
- **Slow writer:** rows are written on a worker thread, so a slow disk fills the window instead of
  inflating request latency. The limiter is then unsaturated, so the limit neither grows nor is
  cut.
- **Retry budget:** each overshoot of capacity costs retries. In the rejecting scenario that was
  about 53 retries per 1,000 records.

## Evidence
Unit tests in `tests/unit/test_control.py` use a fake clock. Integration tests in
`tests/integration/test_adaptive_and_sharing.py` cover rejecting capacity, the rate limit with
Retry-After, the slow writer, and pacing. Mutants that remove each listed rule are killed
(ROADMAP.md).
