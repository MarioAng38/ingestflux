"""Real process crashes (``os._exit``: no finally blocks, no cleanup) at every publication
lifecycle point, followed by a normal recovery run."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import config_sets, run_export

from ingestflux.engine import validate

POINTS_BEFORE_COMMIT = ["mid_stream", "staged", "validated", "before_rename", "before_commit"]
POINTS_AFTER_COMMIT = ["after_commit", "during_cleanup"]


def cli_export(url: str, out: Path, crash_at: str | None) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "PYTHONUTF8": "1"}
    env.pop("INGESTFLUX_TEST_CRASH_AT", None)
    if crash_at:
        env["INGESTFLUX_TEST_CRASH_AT"] = crash_at
    args = [sys.executable, "-m", "ingestflux", "export", "--quiet"]
    for k, v in config_sets(url, out, output__keep_generations=1).items():
        args += ["--set", f"{k}={v}"]
    return subprocess.run(args, env=env, capture_output=True, text=True, timeout=60)


@pytest.mark.parametrize("point", POINTS_BEFORE_COMMIT + POINTS_AFTER_COMMIT)
def test_crash_then_recover(make_sim, tmp_path, point):
    sim = make_sim(records=25)
    run_export(sim.url, tmp_path, output__keep_generations=1)
    g1_csv = (tmp_path / "generations" / "g00000001" / "records.csv").read_bytes()

    r = cli_export(sim.url, tmp_path, crash_at=point)
    assert r.returncode == 86, r.stderr

    current = (tmp_path / "CURRENT").read_text().strip()
    if point in POINTS_BEFORE_COMMIT:
        assert current == "g00000001"
        assert (tmp_path / "generations" / "g00000001" / "records.csv").read_bytes() == g1_csv
    else:
        assert current == "g00000002"
    validate(tmp_path)  # whatever CURRENT names is intact and matches its manifest

    r = cli_export(sim.url, tmp_path, crash_at=None)  # recovery run
    assert r.returncode == 0, r.stderr
    m = validate(tmp_path)
    assert list((tmp_path / "staging").iterdir()) == []
    assert [p.name for p in (tmp_path / "generations").iterdir()] == [m["generation"]]
    assert not (tmp_path / "CURRENT.tmp").exists()
