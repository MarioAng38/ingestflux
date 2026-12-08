"""`ingestflux tune` end to end against the simulator."""

from __future__ import annotations

import json

from conftest import config_sets, run_export

from ingestflux import tuning
from ingestflux.cli import main
from ingestflux_sim.reference import expected_digest


def tune(url: str, out, *args: str) -> int:  # type: ignore[no-untyped-def]
    sets = config_sets(url, out)
    del sets["run.adaptive"]  # tuning itself is mode-independent; keep the default
    argv = ["tune"]
    for k, v in sets.items():
        argv += ["--set", f"{k}={v}"]
    return main([*argv, *args])


def test_tune_finds_server_capacity_and_auto_mode_uses_it(make_sim, tmp_path, capsys):
    sim = make_sim(records=400, latency_ms=5, max_concurrency=8, reject_overload=True)
    assert (
        tune(sim.url, tmp_path, "--candidates", "1,2,4,8,16,32", "--sample", "60", "--trials", "1")
        == 0
    )
    assert not (tmp_path / "CURRENT").exists()  # trials never publish
    saved = json.loads((tmp_path / tuning.TUNING_FILE).read_text())
    (entry,) = saved.values()
    assert 4 <= entry["concurrency"] <= 8  # at or just under the server's capacity
    assert "rejected" in capsys.readouterr().out  # the ladder ran into the capacity

    sim.state.requests.clear()
    m = run_export(sim.url, tmp_path, run__adaptive="auto")
    assert m["concurrency"]["mode"] == "fixed"
    assert m["concurrency"]["limit"] == entry["concurrency"]
    assert m["concurrency"]["decision"].startswith(f"fixed {entry['concurrency']}: tuned")
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]


def test_tune_climbs_while_concurrency_pays(make_sim, tmp_path):
    sim = make_sim(records=300, latency_ms=5)
    assert (
        tune(sim.url, tmp_path, "--candidates", "1,2,4,8", "--sample", "40", "--trials", "1") == 0
    )
    (entry,) = json.loads((tmp_path / tuning.TUNING_FILE).read_text()).values()
    assert entry["concurrency"] == 8


def test_tune_with_nothing_acceptable_saves_nothing(make_sim, tmp_path):
    sim = make_sim(records=50, fail_records={"R0000001": 404})
    assert tune(sim.url, tmp_path, "--candidates", "1,2", "--sample", "10", "--trials", "1") == 3
    assert not (tmp_path / tuning.TUNING_FILE).exists()


def test_tune_compares_wires_and_auto_mode_uses_the_winner(make_sim, tmp_path):
    """Over a slow shared link bytes matter: plain JSON must lose; auto exports use the winner."""
    sim = make_sim(records=200, grpc=True, latency_ms=2, bandwidth_mbps=4)
    rc = tune(
        sim.url,
        tmp_path,
        "--candidates",
        "4,8",
        "--sample",
        "40",
        "--trials",
        "1",
        "--set",
        f"source.grpc_target={sim.grpc_target}",
    )
    assert rc == 0
    (entry,) = json.loads((tmp_path / tuning.TUNING_FILE).read_text()).values()
    assert [c["wire"] for c in entry["wire_candidates"]] == ["json", "json-gzip", "grpc"]
    assert entry["wire"] in ("json-gzip", "grpc")
    m = run_export(
        sim.url,
        tmp_path,
        run__adaptive="auto",
        source__wire="auto",
        source__grpc_target=sim.grpc_target,
    )
    assert m["wire"]["format"] == entry["wire"]
    assert m["wire"]["decision"].startswith(f"{entry['wire']}: tuned")
    assert m["outputs"]["records.csv"]["sha256"] == expected_digest(sim.spec)[0]
