# ADR 0006: Retries bounded per request, per run, and in time

Status: accepted, implemented (Phase 2).

## Problem
Transient failures (timeouts, connection resets, 429, 5xx) are normal. Retrying them helps, but
retries also **multiply load exactly when a server is struggling**. With 4 attempts, a full outage
turns N requests into 4N. A job must also never retry indefinitely.

## Decision (`transport.RetryPolicy`, `http.*` config)
| Bound | Default | Purpose |
|---|---|---|
| `max_attempts` per request | 4 | caps the per-request amplification |
| Run retry budget: `retries ≤ max(retry_budget_min, concurrency ceiling + 1) + retry_budget_ratio × attempts` | max(10, ceiling+1) + 10% | caps the *aggregate* amplification at about 1.1× during a broad failure. A few isolated flaky requests still get their full attempts. **Revised in Phase 3:** the floor is at least the concurrency ceiling, see below |
| `max_retry_after_s` | 60 s | a server asking for a longer wait fails the run now instead of stalling it |
| `run.deadline_s` (engine, `asyncio.timeout`) | 3600 s | bounds total wall time, including backoff sleeps |

- **Retried:** connect/read timeouts, connection errors, 408, 429, 500, 502, 503, 504. All requests
  are GETs, so retrying them is safe.
- **Never retried:** 3xx (redirects are refused), 401/403, other 4xx, wrong content type,
  oversized or invalid JSON, integrity violations.
- **Backoff:** "full jitter", meaning a uniform random wait between 0 and
  `min(backoff_max_s, backoff_base_s · 2^(attempt-1))`. This de-synchronises concurrent retries.
  When the server sends `Retry-After` (in seconds or as an HTTP date), the wait is at least that
  long.
- **Telemetry:** `http_retries`, `retry_after_honoured`, and `retry_gave_up_<reason>`. The reason
  is `max_attempts`, `retry_budget` or `retry_after_too_long`. Every *attempt* is counted as an HTTP
  request, so client counts still reconcile exactly with the simulator.

## Alternatives
- *Unlimited retries with exponential backoff:* violates "no indefinitely retrying job".
- *Circuit breaker:* overlaps with the retry budget for a single-source batch job. Adaptive
  concurrency (Phase 3) is the better place to slow down under sustained throttling.
- *Retry the whole run:* that is the scheduler's or operator's job. Strict mode preserves the
  previous output, so re-running is safe.

## Limitations
- The budget is per run and per process. It does not coordinate across simultaneous runs (those
  are rejected by the output lock anyway), nor with other clients of the same API.
- Within a single source origin, the budget does not distinguish endpoints.
- Phase 2 has no AIMD, so a client whose concurrency is too high for the server keeps hitting
  rejections. The retry budget is what eventually stops it (see the reject-overload benchmark).
  That is the motivation for Phase 3.

## Evidence
`tests/integration/test_concurrent_export.py`, with every assertion checked against the
simulator's per-record hit counts:
- a flaky record succeeds after exactly N+1 attempts;
- attempts stop at `max_attempts`;
- 404 and 403 are hit exactly once;
- `Retry-After: 1` delays the retry by at least 1 s;
- `Retry-After: 120` with a 30 s cap fails without waiting;
- a 40-record outage stops at the 5-retry budget;
- a stalled response is retried after the read timeout;
- an overloaded server (503 above capacity) still yields a correct export.

`tests/unit/test_transport.py::test_parse_retry_after` covers the header parsing. Five mutants
(no attempt limit, no budget, ignored or uncapped Retry-After, retrying 4xx, never retrying) are
killed.

## Revision (Phase 3): the budget floor scales with concurrency
The Phase 3 rate-limit benchmark exposed a defect in the original floor of 10. A single burst of
throttled responses, where every in-flight request got a 429 at the same moment and the controller
correctly treated them as **one** congestion event, needed about 18 retries. Ten plus 10% of about
60 attempts only allowed about 16, so the export failed after roughly 60 requests. Any run with
concurrency above about 10 was exposed to this from a single momentary blip.

Retrying each in-flight request once after one event is a 1× re-send of one window, not a retry
storm. The floor is now `max(http.retry_budget_min, run.ceiling + 1)`. Repeated waves against a
saturated server, which is the storm the budget exists to stop, still exhaust it.

Evidence:
- `test_one_burst_at_full_concurrency_does_not_exhaust_budget`: 24 simultaneous failures at
  concurrency 24 complete with 24 retries.
- The mutant that reverts the floor is killed.
- The benchmark files measured before the fix are kept as `*.v2-before-budget-floor.json`.
