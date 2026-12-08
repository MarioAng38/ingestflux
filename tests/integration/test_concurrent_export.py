"""Concurrent exports and retries against the simulator, reconciled with its ground truth."""

from __future__ import annotations

import time

import pytest
from conftest import run_export

from ingestflux.errors import AuthError, SourceError, TransientSourceError
from ingestflux_sim.reference import expected_digest


@pytest.mark.parametrize("concurrency", [1, 4, 32])
def test_concurrent_output_equals_reference(make_sim, tmp_path, concurrency):
    sim = make_sim(records=120, latency_ms=2)
    m = run_export(sim.url, tmp_path, source__page_size=25, run__concurrency=concurrency)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)
    # Real overlap happened, and never more than concurrency + 1 pagination request.
    assert sim.state.peak_inflight <= concurrency + 1
    if concurrency > 1:
        assert sim.state.peak_inflight > 1
    assert m["telemetry"]["peaks"]["http_inflight"] <= concurrency + 1


def test_transient_failures_are_retried(make_sim, tmp_path):
    sim = make_sim(records=30, flaky_records={"R0000007": (503, 2), "R0000020": (429, 1)})
    m = run_export(sim.url, tmp_path, run__concurrency=4)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert sim.state.detail_hits["R0000007"] == 3
    assert sim.state.detail_hits["R0000020"] == 2
    assert m["telemetry"]["counters"]["http_retries"] == 3
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)  # attempts reconcile


def test_attempts_are_bounded(make_sim, tmp_path):
    sim = make_sim(records=10, flaky_records={"R0000004": (503, 99)})
    with pytest.raises(TransientSourceError, match="gave up after 3 attempt"):
        run_export(sim.url, tmp_path, http__max_attempts=3)
    assert sim.state.detail_hits["R0000004"] == 3


@pytest.mark.parametrize(("status", "error"), [(404, SourceError), (403, AuthError)])
def test_permanent_errors_are_not_retried(make_sim, tmp_path, status, error):
    sim = make_sim(records=10, fail_records={"R0000004": status})
    with pytest.raises(error) as exc:
        run_export(sim.url, tmp_path)
    assert not isinstance(exc.value, TransientSourceError)
    assert sim.state.detail_hits["R0000004"] == 1


def test_retry_after_is_honoured(make_sim, tmp_path):
    sim = make_sim(records=3, flaky_records={"R0000002": (429, 1)}, flaky_retry_after_s=1)
    t0 = time.perf_counter()
    m = run_export(sim.url, tmp_path, run__concurrency=1)
    assert time.perf_counter() - t0 >= 1.0
    assert m["telemetry"]["counters"]["retry_after_honoured"] == 1


def test_excessive_retry_after_fails_fast(make_sim, tmp_path):
    sim = make_sim(records=3, flaky_records={"R0000002": (503, 1)}, flaky_retry_after_s=120)
    t0 = time.perf_counter()
    with pytest.raises(TransientSourceError, match="retry_after_too_long"):
        run_export(sim.url, tmp_path, http__max_retry_after_s=30)
    assert time.perf_counter() - t0 < 5


def test_retry_budget_caps_amplification(make_sim, tmp_path):
    """Many failing records: total retries stop at the run budget, not attempts x records."""
    flaky = {f"R{i:07d}": (503, 99) for i in range(1, 41)}
    sim = make_sim(records=40, flaky_records=flaky)
    with pytest.raises(TransientSourceError, match="retry_budget"):
        run_export(
            sim.url,
            tmp_path,
            run__concurrency=8,
            http__max_attempts=10,
            http__retry_budget_min=5,
            http__retry_budget_ratio=0,
        )
    total_detail = sim.state.requests["detail"]
    # floor = max(5, concurrency 8 + 1) = 9: one attempt each + at most 9 retries
    assert total_detail <= 40 + 9


def test_read_timeout_is_retried(make_sim, tmp_path):
    sim = make_sim(records=5, stall_records={"R0000003": (2.0, 1)})
    m = run_export(sim.url, tmp_path, http__read_timeout_s=0.3)
    assert sim.state.detail_hits["R0000003"] == 2
    assert m["telemetry"]["counters"]["http_retries"] == 1


def test_overloaded_server_recovers_through_retries(make_sim, tmp_path):
    """Capacity 4 with rejection; client concurrency 16 -> 503s, retried with backoff."""
    sim = make_sim(records=60, latency_ms=5, max_concurrency=4, reject_overload=True)
    m = run_export(
        sim.url, tmp_path, run__concurrency=16, http__max_attempts=10, http__retry_budget_ratio=5
    )
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert sim.state.rejected > 0
    assert m["telemetry"]["counters"]["http_retries"] == sim.state.rejected
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)


def test_one_burst_at_full_concurrency_does_not_exhaust_budget(make_sim, tmp_path):
    """24 records fail once, together, at concurrency 24: one congestion event. Retrying each
    once must not trip the retry budget (whose floor is >= the concurrency ceiling)."""
    flaky = {f"R{i:07d}": (503, 1) for i in range(1, 25)}
    sim = make_sim(records=24, flaky_records=flaky, latency_ms=2)
    m = run_export(sim.url, tmp_path, run__concurrency=24)
    assert m["telemetry"]["counters"]["http_retries"] == 24
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
