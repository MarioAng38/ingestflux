"""Persistent incremental reuse, judged against the simulator's counters and the
mutation-aware independent reference."""

from __future__ import annotations

import json
import urllib.request

import pytest
from conftest import run_export

import ingestflux.adapters.synthetic as synthetic
from ingestflux.engine import validate
from ingestflux.errors import IntegrityError, SourceError
from ingestflux_sim import dataset as ds
from ingestflux_sim.reference import expected_digest


def gen_dir(out, m):  # type: ignore[no-untyped-def]
    return out / "generations" / m["generation"]


def mutate(sim, **kw: float) -> ds.Mutation:  # type: ignore[no-untyped-def]
    """Mutate through the real control endpoint (same port, so the same source identity)."""
    q = "&".join(f"{k}={v}" for k, v in {"epoch": 1, **kw}.items())
    req = urllib.request.Request(f"{sim.url}/_sim/mutate?{q}", method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return ds.Mutation(**json.load(r)["mutation"])


def test_warm_unchanged_reuses_everything(make_sim, tmp_path):
    sim = make_sim(records=120, resources=6, latency_ms=1)
    cold = run_export(sim.url, tmp_path, source__page_size=25)
    assert cold["incremental"]["status"] == "cold: no previous generation"
    sim.state.requests.clear()
    warm = run_export(sim.url, tmp_path, source__page_size=25)
    assert warm["incremental"]["status"].startswith("warm")
    assert warm["outputs"]["records.csv"]["sha256"] == cold["outputs"]["records.csv"]["sha256"]
    inc = warm["incremental"]
    assert (inc["cache_reused"], inc["remote_fetched"]) == (120, 0)
    distinct = len({ds.record(sim.spec, ds.record_id(i))["owner"] for i in range(120)})
    # Server-counted: no detail requests at all; one revalidation per distinct resource.
    assert sim.state.requests["detail"] == 0
    assert sim.state.requests["resource"] == distinct
    assert warm["telemetry"]["http_requests"] == dict(sim.state.requests)
    validate(tmp_path)


def test_changes_inserts_and_deletes_match_reference_and_cold_run(make_sim, tmp_path):
    sim = make_sim(records=200, resources=6)
    run_export(sim.url, tmp_path, source__page_size=30)
    m = mutate(sim, change=0.1, insert=7, delete=0.05)
    view = ds.View(sim.spec, m)
    sim.state.requests.clear()
    warm = run_export(sim.url, tmp_path, source__page_size=30)

    digest, rows = expected_digest(sim.spec, mutation=m)
    assert (warm["outputs"]["records.csv"]["sha256"], warm["outputs"]["records.csv"]["rows"]) == (
        digest, rows)  # fmt: skip
    changed = sum(view.record_revision(i) > 1 for i in view.indices)
    inc = warm["incremental"]
    assert inc["cache_revision_changed"] == changed > 0
    assert inc["cache_miss"] == 7  # exactly the inserted records
    assert inc["remote_fetched"] == changed + 7 == sim.state.requests["detail"]
    assert inc["cache_reused"] == len(view) - changed - 7

    cold = run_export(sim.url, tmp_path / "fresh", source__page_size=30)
    assert cold["outputs"]["records.csv"]["sha256"] == digest  # warm == fresh cold export


def test_linked_resource_change_without_parent_change_is_detected(make_sim, tmp_path):
    sim = make_sim(records=150, resources=8)
    run_export(sim.url, tmp_path)
    m = mutate(sim, resource_change=0.5)
    view = ds.View(sim.spec, m)
    affected = sum(view.resource_revision(str(view.record(i)["owner"])) > 1 for i in view.indices)
    assert affected > 0
    warm = run_export(sim.url, tmp_path)
    assert warm["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec, mutation=m)[0]
    inc = warm["incremental"]
    assert inc["cache_revision_changed"] == 0  # no record revision changed ...
    assert inc["cache_dependency_changed"] == affected  # ... yet every dependent was refetched
    assert inc["remote_fetched"] == affected


def test_corrupted_cache_is_never_trusted(make_sim, tmp_path):
    sim = make_sim(records=60)
    cold = run_export(sim.url, tmp_path)
    cache = gen_dir(tmp_path, cold) / "cache.sqlite"
    data = bytearray(cache.read_bytes())
    data[len(data) // 2] ^= 0xFF  # a single flipped byte
    cache.write_bytes(bytes(data))
    with pytest.raises(IntegrityError, match=r"cache.sqlite does not match"):
        validate(tmp_path)
    warm = run_export(sim.url, tmp_path)
    assert warm["incremental"]["status"].startswith("cold: cache checksum mismatch")
    assert warm["incremental"]["cache_reused"] == 0
    assert warm["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]


def test_cache_copied_from_another_generation_is_rejected(make_sim, tmp_path):
    """G19: an output can only be combined with the cache published in the same generation."""
    sim = make_sim(records=40)
    g1 = run_export(sim.url, tmp_path)
    mutate(sim, change=0.5)
    g2 = run_export(sim.url, tmp_path, output__keep_generations=2)
    (gen_dir(tmp_path, g2) / "cache.sqlite").write_bytes(
        (gen_dir(tmp_path, g1) / "cache.sqlite").read_bytes()
    )
    warm = run_export(sim.url, tmp_path)
    assert warm["incremental"]["status"].startswith("cold: cache checksum mismatch")


@pytest.mark.parametrize("change", ["formula_escape", "mapping_version"])
def test_incompatible_cache_is_ignored(make_sim, tmp_path, monkeypatch, change):
    sim = make_sim(records=30)
    run_export(sim.url, tmp_path)
    sets = {}
    if change == "formula_escape":
        sets["output__formula_escape"] = False
    else:
        monkeypatch.setattr(synthetic.SyntheticAdapter, "version", "2")
    warm = run_export(sim.url, tmp_path, **sets)
    assert warm["incremental"]["status"].startswith("cold: incompatible cache")
    assert warm["incremental"]["cache_reused"] == 0


def test_failed_warm_run_keeps_previous_output_and_cache(make_sim, tmp_path):
    sim = make_sim(records=50)
    g1 = run_export(sim.url, tmp_path)
    before = (gen_dir(tmp_path, g1) / "cache.sqlite").read_bytes()
    mutate(sim, change=0.2)
    sim.state.faults.fail_records = {"R0000049": 404}
    with pytest.raises(SourceError):
        run_export(sim.url, tmp_path)
    assert (gen_dir(tmp_path, g1) / "cache.sqlite").read_bytes() == before
    assert validate(tmp_path)["generation"] == g1["generation"]
    sim.state.faults.fail_records = {}
    warm = run_export(sim.url, tmp_path)
    assert warm["incremental"]["status"] == f"warm: reusing cache of {g1['generation']}"
    assert warm["incremental"]["cache_reused"] > 0


def test_incremental_can_be_disabled(make_sim, tmp_path):
    sim = make_sim(records=20)
    m1 = run_export(sim.url, tmp_path, incremental__enabled=False)
    m2 = run_export(sim.url, tmp_path, incremental__enabled=False)
    assert m1["cache"] is None and not (gen_dir(tmp_path, m1) / "cache.sqlite").exists()
    assert m2["incremental"]["remote_fetched"] == 20


@pytest.mark.parametrize("parallel", [1, 4])
def test_parallel_pagination_is_equivalent(make_sim, tmp_path, parallel):
    sim = make_sim(records=95, latency_ms=3)
    m = run_export(sim.url, tmp_path, source__page_size=10, source__parallel_pages=parallel,
                   incremental__enabled=False)  # fmt: skip
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert sim.state.requests["list"] == 10
    assert m["consistency"] == "snapshot_verified"
    if parallel > 1:
        assert m["telemetry"]["counters"]["parallel_pagination"] == 1
        assert m["telemetry"]["peaks"]["pages_inflight"] > 1


def test_parallel_pagination_restarts_on_snapshot_change(make_sim, tmp_path):
    sim = make_sim(records=95, snapshot_change_after_pages=3)
    m = run_export(sim.url, tmp_path, source__page_size=10, source__parallel_pages=4)
    assert m["telemetry"]["counters"]["traversal_restarts"] == 1
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]


def test_rows_with_unverifiable_dependencies_are_not_reused(make_sim, tmp_path, monkeypatch):
    """An adapter that cannot revalidate dependencies gets no reuse for rows that have them."""
    sim = make_sim(records=25)
    run_export(sim.url, tmp_path)
    monkeypatch.delattr(synthetic.SyntheticAdapter, "revalidate")
    warm = run_export(sim.url, tmp_path)
    assert warm["incremental"]["cache_unverifiable"] == 25
    assert warm["incremental"]["cache_reused"] == 0


def test_cache_writer_losing_rows_fails_the_run(make_sim, tmp_path, monkeypatch):
    from ingestflux.incremental import CacheWriter

    original = CacheWriter.add_many

    def lossy(self, records):  # type: ignore[no-untyped-def]
        original(self, records[1:])
        self.rows += 1  # pretends it wrote everything

    monkeypatch.setattr(CacheWriter, "add_many", lossy)
    sim = make_sim(records=10)
    with pytest.raises(IntegrityError):
        run_export(sim.url, tmp_path)
    assert not (tmp_path / "CURRENT").exists()
