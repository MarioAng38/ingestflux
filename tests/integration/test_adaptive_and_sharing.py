"""Phase 3 mechanisms against the real simulator, judged by its ground-truth counters."""

from __future__ import annotations

import time

import pytest
from conftest import run_export

import ingestflux.engine as engine
from ingestflux.output import CsvSink
from ingestflux_sim import dataset as ds
from ingestflux_sim.reference import expected_digest


def distinct_owners(spec: ds.DatasetSpec) -> int:
    return len({ds.record(spec, ds.record_id(i))["owner"] for i in range(spec.records)})


def test_single_flight_verified_by_server_counts(make_sim, tmp_path):
    """G09: 32 concurrent records, few shared resources, cache *off*: every resource is
    requested exactly once anyway, because concurrent lookups share the flight."""
    sim = make_sim(records=200, resources=5, latency_ms=5)
    m = run_export(sim.url, tmp_path, run__concurrency=32, cache__shared_max_entries=0)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    c = m["telemetry"]["counters"]
    assert c["single_flight_followers"] > 0  # deduplication really happened concurrently
    assert sim.state.requests["resource"] == c["shared_cache_misses"]
    assert sim.state.requests["resource"] + c["single_flight_followers"] == 200
    assert m["derived"]["shared_requests_avoided"] == 200 - sim.state.requests["resource"]


@pytest.mark.parametrize(
    ("sets", "expect"),
    [
        ({"cache__single_flight": False, "cache__shared_max_entries": 0}, "all"),
        ({"cache__single_flight": True, "cache__shared_max_entries": 0}, "between"),
        ({"cache__single_flight": True}, "distinct"),
        ({"cache__single_flight": False}, "between_or_distinct"),
    ],
)
def test_sharing_modes_change_requests_not_output(make_sim, tmp_path, sets, expect):
    sim = make_sim(records=150, resources=5, latency_ms=3)
    m = run_export(sim.url, tmp_path, run__concurrency=16, **sets)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    n, d = sim.state.requests["resource"], distinct_owners(sim.spec)
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)
    if expect == "all":
        assert n == 150
    elif expect == "distinct":
        assert n == d
    elif expect == "between":
        assert d <= n < 150
    else:
        assert d <= n < 150


def test_adaptive_completes_where_fixed_overload_fails(make_sim, tmp_path):
    """Capacity 8 with immediate 503 rejection: fixed 64 exhausts its retry budget (Phase 2
    benchmark); AIMD starting at 4 with a ceiling of 64 finds the capacity and finishes."""
    sim = make_sim(records=300, latency_ms=5, max_concurrency=8, reject_overload=True)
    m = run_export(
        sim.url,
        tmp_path,
        run__adaptive=True,
        run__concurrency=4,
        run__max_concurrency=64,
        cache__shared_max_entries=0,
        cache__single_flight=False,
        # AIMD keeps probing a hard capacity, so one request can lose the race several times in a
        # row (measured ~2 in 80 runs with 4 attempts); this test is about completion.
        http__max_attempts=8,
    )
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    conc = m["concurrency"]
    assert conc["mode"] == "aimd" and m["telemetry"]["counters"]["aimd_decreases"] >= 1
    assert conc["max_limit_seen"] >= 8  # it did probe up to the capacity
    assert conc["max_limit_seen"] < 64  # ... and never ran away to the ceiling
    assert all(e["why"] for e in conc["events"])
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)


def test_adaptive_respects_rate_limit_and_retry_after(make_sim, tmp_path):
    sim = make_sim(records=60, rate_limit_rps=150, rate_limit_burst=5)
    t0 = time.perf_counter()
    m = run_export(
        sim.url,
        tmp_path,
        run__adaptive=True,
        run__concurrency=16,
        http__max_attempts=8,
        http__retry_budget_ratio=1,
    )
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert sim.state.throttled > 0
    assert m["telemetry"]["counters"]["aimd_decreases"] >= 1
    assert time.perf_counter() - t0 >= 1.0  # the 1 s Retry-After paused the client


def test_slow_writer_does_not_pollute_request_latency(make_sim, tmp_path, monkeypatch):
    """The adaptive controller reads request latency as a server congestion signal, so a slow
    disk must never show up *in request latency*. Writes run on a worker thread: a disk that turns
    slow mid-run surfaces as back-pressure (a full window) while measured latency stays at the
    server's ~2 ms. (A writer on the event loop would add its 50 ms stalls to every in-flight
    request; counting controller cuts cannot show this reliably, because by design a permanent
    level shift costs exactly one cut, which noise can also cause.)"""

    class DegradingSink(CsvSink):
        batches = 0

        def write_many(self, rows):  # type: ignore[no-untyped-def]
            DegradingSink.batches += 1
            if DegradingSink.batches > 20:
                time.sleep(0.05)  # disk turns slow; blocks only the writer thread
            super().write_many(rows)

    monkeypatch.setattr(engine, "CsvSink", DegradingSink)
    monkeypatch.setattr(engine, "WRITE_BATCH", 4)
    sim = make_sim(records=200, latency_ms=2)
    m = run_export(
        sim.url,
        tmp_path,
        run__adaptive=True,
        run__concurrency=8,
        run__window=32,
        run__max_concurrency=8,
    )
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["telemetry"]["latency"]["detail"]["p90_ms"] < 25, m["telemetry"]["latency"]
    assert m["telemetry"]["peaks"]["window"] == 32  # the slowness surfaced as back-pressure


def test_pacing_keeps_client_under_a_rate_limit(make_sim, tmp_path):
    """A rate limit that even one-at-a-time requests exceed needs pacing, not concurrency."""
    sim = make_sim(records=40, rate_limit_rps=100, rate_limit_burst=5)
    t0 = time.perf_counter()
    m = run_export(sim.url, tmp_path, run__concurrency=8, http__max_requests_per_s=80)
    elapsed = time.perf_counter() - t0
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert sim.state.throttled == 0
    n = sim.state.requests["total"]
    assert elapsed >= (n - 1) / 80 * 0.9  # really paced
