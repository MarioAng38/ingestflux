"""The three wire formats against the same simulator state: identical output, reconciled request
and byte counts, and the same failure semantics."""

from __future__ import annotations

import pytest
from conftest import run_export

from ingestflux.errors import (
    AuthError,
    ConfigError,
    IntegrityError,
    MalformedResponse,
    SourceError,
    TransientSourceError,
)
from ingestflux_sim import dataset as ds
from ingestflux_sim.reference import expected_digest

WIRES = ["json", "json-gzip", "grpc"]


def export(sim, out, wire, **kw):  # type: ignore[no-untyped-def]
    return run_export(sim.url, out, source__wire=wire, source__grpc_target=sim.grpc_target, **kw)


@pytest.mark.parametrize("wire", WIRES)
def test_every_wire_produces_the_reference_and_reconciles(make_sim, tmp_path, wire):
    sim = make_sim(records=150, grpc=True, latency_ms=1)
    m = export(sim, tmp_path, wire, run__concurrency=8, source__page_size=40)
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["wire"]["format"] == wire
    assert m["telemetry"]["http_requests"] == dict(sim.state.requests)
    # Bytes on the wire as counted by the client equal the bytes the server sent.
    assert m["telemetry"]["wire_bytes_received"] == sim.state.wire_bytes["total"]


def test_gzip_and_grpc_send_fewer_bytes_than_json(make_sim, tmp_path):
    sim = make_sim(records=200, grpc=True)
    sizes = {}
    for w in WIRES:
        sim.state.wire_bytes.clear()
        m = export(sim, tmp_path / w, w, incremental__enabled=False)
        sizes[w] = sim.state.wire_bytes["total"]
        if w != "grpc":
            decoded = m["telemetry"]["http_bytes_received"]
            sizes[f"{w}-decoded"] = decoded
    assert sizes["json-gzip"] < sizes["json"] and sizes["grpc"] < sizes["json"]
    assert sizes["json-gzip-decoded"] == sizes["json-decoded"] == sizes["json"]


@pytest.mark.parametrize("wire", WIRES)
def test_failure_semantics_match_across_wires(make_sim, tmp_path, wire):
    flaky = make_sim(records=20, grpc=True, flaky_records={"R0000005": (503, 2)})
    m = export(flaky, tmp_path / "a", wire)
    assert (
        flaky.state.detail_hits["R0000005"] == 3 and m["telemetry"]["counters"]["http_retries"] == 2
    )
    for status, error in ((404, SourceError), (403, AuthError)):
        sim = make_sim(records=10, grpc=True, fail_records={"R0000004": status})
        with pytest.raises(error) as exc:
            export(sim, tmp_path / f"s{status}", wire)
        assert not isinstance(exc.value, TransientSourceError)
        assert sim.state.detail_hits["R0000004"] == 1  # permanent: never retried
    bad = make_sim(records=10, grpc=True, malformed_records={"R0000003"})
    with pytest.raises(MalformedResponse):
        export(bad, tmp_path / "m", wire)


@pytest.mark.parametrize("wire", WIRES)
def test_snapshot_restart_and_parallel_pages_on_every_wire(make_sim, tmp_path, wire):
    sim = make_sim(records=95, grpc=True, snapshot_change_after_pages=3)
    m = export(sim, tmp_path, wire, source__page_size=10, source__parallel_pages=4)
    assert m["telemetry"]["counters"]["traversal_restarts"] == 1
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    sim2 = make_sim(records=95, grpc=True, snapshot_change_after_pages=3)
    with pytest.raises(IntegrityError):
        export(sim2, tmp_path / "x", wire, source__page_size=10, source__max_restarts=0)


def test_grpc_adaptive_and_single_flight(make_sim, tmp_path):
    sim = make_sim(
        records=300, resources=5, grpc=True, latency_ms=5, max_concurrency=8, reject_overload=True
    )
    m = export(
        sim,
        tmp_path,
        "grpc",
        run__adaptive=True,
        run__concurrency=4,
        run__max_concurrency=64,
        http__max_attempts=8,
    )
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
    assert m["telemetry"]["counters"]["aimd_decreases"] >= 1  # rejections reached the controller
    distinct = len({ds.record(sim.spec, ds.record_id(i))["owner"] for i in range(300)})
    assert m["telemetry"]["http_requests"]["resource"] == distinct


def test_grpc_incremental_reuse_and_wire_switch_goes_cold(make_sim, tmp_path):
    sim = make_sim(records=60, resources=6, grpc=True)
    export(sim, tmp_path, "grpc")
    sim.state.requests.clear()
    warm = export(sim, tmp_path, "grpc")
    assert warm["incremental"]["cache_reused"] == 60
    assert sim.state.requests["detail"] == 0  # revalidated resources only, over gRPC
    switched = export(sim, tmp_path, "json")  # different dependency keys: incompatible cache
    assert switched["incremental"]["status"].startswith("cold: incompatible")
    same_family = export(sim, tmp_path, "json-gzip")  # json and json-gzip share a cache
    assert same_family["incremental"]["cache_reused"] == 60


def test_grpc_needs_a_target_and_respects_the_loopback_rule(make_sim, tmp_path):
    sim = make_sim(records=5)
    with pytest.raises(ConfigError, match="grpc_target"):
        run_export(sim.url, tmp_path, source__wire="grpc")
    from ingestflux.wire_grpc import check_target

    assert check_target("127.0.0.1:5000", True)[1] is True  # plaintext: loopback + switch only
    assert check_target("10.0.0.5:5000", True)[1] is False  # off-loopback: TLS
    assert check_target("127.0.0.1:5000", False)[1] is False  # no local-test switch: TLS
    with pytest.raises(ConfigError):
        check_target("no-port", True)
