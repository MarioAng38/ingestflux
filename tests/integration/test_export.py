"""End-to-end exports against the real simulator over real HTTP, checked against the
independent reference implementation and the simulator's ground-truth request counters."""

from __future__ import annotations

import hashlib
import math
from pathlib import Path

import pytest
from conftest import run_export

from ingestflux.engine import validate
from ingestflux.errors import AuthError, IntegrityError, LockBusy, MalformedResponse, SourceError
from ingestflux.publish import Publisher
from ingestflux_sim import dataset as ds
from ingestflux_sim.reference import expected_digest


def committed(out: Path) -> tuple[str, bytes]:
    gen = (out / "CURRENT").read_text().strip()
    return gen, (out / "generations" / gen / "records.csv").read_bytes()


@pytest.mark.parametrize("page_size", [1, 7, 53, 1000])
def test_export_matches_reference_and_server_counts(make_sim, tmp_path, page_size):
    sim = make_sim(records=53)
    m = run_export(sim.url, tmp_path, source__page_size=page_size)

    digest, rows = expected_digest(sim.spec)
    out = m["outputs"]["records.csv"]
    assert (out["sha256"], out["rows"]) == (digest, rows) == (out["sha256"], 53)
    assert hashlib.sha256(committed(tmp_path)[1]).hexdigest() == digest
    assert m["consistency"] == "snapshot_verified"

    pages = math.ceil(53 / page_size)
    # Single-flight + cache (default on): exactly one GET per *distinct* linked resource.
    distinct = len({ds.record(sim.spec, ds.record_id(i))["owner"] for i in range(53)})
    expected = {"list": pages, "detail": 53, "resource": distinct, "total": pages + 53 + distinct}
    assert dict(sim.state.requests) == expected  # ground truth from the server
    assert m["telemetry"]["http_requests"] == expected  # client accounting agrees
    c = m["telemetry"]["counters"]
    assert (c["discovered"], c["unique"], c["processed"], c["published"], c["failed"]) == (
        53,
        53,
        53,
        53,
        0,
    )


def test_empty_dataset_publishes_header_only(make_sim, tmp_path):
    sim = make_sim(records=0)
    m = run_export(sim.url, tmp_path)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["outputs"]["records.csv"]["rows"] == 0


def test_repeat_exports_rotate_generations(make_sim, tmp_path):
    sim = make_sim(records=10)
    ms = [run_export(sim.url, tmp_path, output__keep_generations=2) for _ in range(3)]
    assert [m["generation"] for m in ms] == ["g00000001", "g00000002", "g00000003"]
    assert ms[2]["previous_generation"] == "g00000002"
    assert sorted(p.name for p in (tmp_path / "generations").iterdir()) == [
        "g00000002",
        "g00000003",
    ]
    assert len({m["outputs"]["records.csv"]["sha256"] for m in ms}) == 1  # deterministic
    assert validate(tmp_path)["generation"] == "g00000003"


@pytest.mark.parametrize(
    ("faults", "error"),
    [
        ({"fail_records": {"R0000031": 500}}, SourceError),
        ({"fail_records": {"R0000031": 404}}, SourceError),
        ({"fail_records": {"R0000031": 403}}, AuthError),
        ({"malformed_records": {"R0000031"}}, MalformedResponse),
        ({"snapshot_change_after_pages": 2, "_restarts": 0}, IntegrityError),
        ({"shift_after_page": 1}, IntegrityError),
    ],
)
def test_failed_export_preserves_previous_generation(make_sim, tmp_path, faults, error):
    good = make_sim(records=53)
    run_export(good.url, tmp_path, source__page_size=10)
    before = committed(tmp_path)

    restarts = faults.pop("_restarts", 1)
    bad = make_sim(records=53, **faults)
    with pytest.raises(error):
        run_export(bad.url, tmp_path, source__page_size=10, source__max_restarts=restarts)

    assert committed(tmp_path) == before  # same generation, byte-identical output
    assert list((tmp_path / "staging").iterdir()) == []
    assert sorted(p.name for p in (tmp_path / "generations").iterdir()) == ["g00000001"]
    validate(tmp_path)


def test_offset_drift_reports_duplicate(make_sim, tmp_path):
    sim = make_sim(records=30, shift_after_page=1)
    with pytest.raises(IntegrityError, match="duplicate record id"):
        run_export(sim.url, tmp_path, source__page_size=10)


def test_concurrent_writer_is_rejected(make_sim, tmp_path):
    sim = make_sim(records=5)
    with Publisher(tmp_path), pytest.raises(LockBusy):
        run_export(sim.url, tmp_path)
    run_export(sim.url, tmp_path)  # lock released -> next run works


def test_validate_detects_tampering(make_sim, tmp_path):
    sim = make_sim(records=5)
    run_export(sim.url, tmp_path)
    gen, data = committed(tmp_path)
    (tmp_path / "generations" / gen / "records.csv").write_bytes(
        data.replace(b"R0000003", b"R0000009")
    )
    with pytest.raises(IntegrityError, match="does not match its manifest"):
        validate(tmp_path)


def test_snapshot_change_recovers_with_bounded_restart(make_sim, tmp_path):
    """The snapshot moves once mid-traversal: the partial traversal is discarded and one restart
    produces a complete, snapshot-verified export. Requests from both attempts still reconcile."""
    sim = make_sim(records=53, snapshot_change_after_pages=2)
    m = run_export(sim.url, tmp_path, source__page_size=10, source__max_restarts=1)
    assert m["telemetry"]["counters"]["traversal_restarts"] == 1
    assert m["consistency"] == "snapshot_verified"
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["telemetry"]["counters"]["processed"] == 53  # last traversal only
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)
