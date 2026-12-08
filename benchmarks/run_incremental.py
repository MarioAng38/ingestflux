"""Cold vs warm benchmark (B5 optimized cold, B6 optimized warm) with change-rate sensitivity.

For each scenario and repetition: reset the simulator to the base dataset (same port, so the same
source identity), run a cold export, mutate the dataset, then run warm exports from copies of
the cold output - with sequential and with parallel pagination (B4 ablation on warm runs).
Every warm output must equal the independent reference export of the *mutated* dataset.

    python benchmarks/run_incremental.py --records 10000 --latency-ms 10 \\
        --scenario change=0 --scenario change=0.01 --scenario resource_change=0.1
"""

from __future__ import annotations

import argparse
import json
import shutil
import statistics
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path
from typing import Any

from run import environment, one_run

from ingestflux_sim.dataset import DatasetSpec, Mutation, View
from ingestflux_sim.reference import expected_digest

OPTIMIZED = {  # B5/B6 client: fixed concurrency (tuned best for this server), sharing on
    "run.adaptive": "false",
    "run.concurrency": "64",
}


def mutate(url: str, **params: Any) -> None:
    q = "&".join(f"{k}={v}" for k, v in params.items())
    req = urllib.request.Request(f"{url}/_sim/mutate?{q}", method="POST")
    with urllib.request.urlopen(req, timeout=30):
        pass


def parse_scenario(text: str) -> dict[str, float]:
    out = {}
    for kv in text.split(","):
        k, _, v = kv.partition("=")
        out[k.strip()] = float(v)
    return out


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--records", type=int, default=10000)
    p.add_argument("--latency-ms", type=float, default=10.0)
    p.add_argument(
        "--scenario",
        action="append",
        required=True,
        help="mutation, e.g. change=0.01 | insert=100,delete=0.01 | resource_change=0.1",
    )
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--parallel-pages", type=int, default=8)
    p.add_argument("--page-size", type=int, default=500)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    a.max_attempts = 4

    spec = DatasetSpec(1, a.records, 50, 200)
    sim = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ingestflux_sim",
            "--port",
            "0",
            "--records",
            str(a.records),
            "--latency-ms",
            str(a.latency_ms),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert sim.stdout is not None
    url = sim.stdout.readline().strip().rsplit(" ", 1)[-1]
    results = {"environment": environment(), "command": sys.argv, "scenarios": []}
    pp = str(a.parallel_pages)
    variants = {
        "B5-cold": {**OPTIMIZED},
        "B6-warm-seq-pages": {**OPTIMIZED},
        f"B6-warm-{pp}-pages": {**OPTIMIZED, "source.parallel_pages": pp},
    }
    try:
        for text in a.scenario:
            params = parse_scenario(text)
            m = Mutation(
                epoch=1, **{k: (int(v) if k == "insert" else v) for k, v in params.items()}
            )
            ref_digest, ref_rows = expected_digest(spec, mutation=m)
            view = View(spec, m)
            runs: dict[str, list[dict[str, Any]]] = {k: [] for k in variants}
            for _ in range(a.repeats):
                with tempfile.TemporaryDirectory(prefix="hf-inc-") as tmp:
                    mutate(url, epoch=0)  # base dataset
                    cold = Path(tmp) / "cold"
                    r = one_run(url, variants["B5-cold"], a, cold, keep_output=True)
                    runs["B5-cold"].append(r)
                    mutate(
                        url,
                        epoch=1,
                        **{k: int(v) if k == "insert" else v for k, v in params.items()},
                    )
                    for label in list(variants)[1:]:
                        out = Path(tmp) / label
                        shutil.copytree(cold, out)
                        w = one_run(url, variants[label], a, out)
                        if w["exit_code"] == 0:
                            w["valid"] = (
                                w["output_sha256"] == ref_digest
                                and w["output_rows"] == ref_rows
                                and w["client_requests"] == w["server_requests"]
                            )
                        runs[label].append(w)
                    r["valid"] = (
                        r["exit_code"] == 0 and r["client_requests"] == r["server_requests"]
                    )
            summary = {}
            for label, rs in runs.items():
                ok = [x for x in rs if x["valid"]]
                walls = [x["engine_wall_seconds"] for x in ok]
                summary[label] = {
                    "valid_runs": f"{len(ok)}/{len(rs)}",
                    "median_s": statistics.median(walls) if walls else None,
                    "min_s": min(walls, default=None),
                    "max_s": max(walls, default=None),
                    "requests_median": statistics.median(x["client_requests"]["total"] for x in ok)
                    if ok
                    else None,
                    "detail_requests_median": statistics.median(
                        x["client_requests"].get("detail", 0) for x in ok
                    )
                    if ok
                    else None,
                    "incremental": ok[0]["incremental"] if ok else None,
                }
            changed = sum(view.record_revision(i) > 1 for i in view.indices)
            results["scenarios"].append(
                {  # type: ignore[attr-defined]
                    "mutation": m.__dict__,
                    "records_after": len(view),
                    "changed_records": changed,
                    "reference": {"sha256": ref_digest, "rows": ref_rows},
                    "summary": summary,
                    "runs": runs,
                }
            )
            line = " | ".join(
                f"{k} {v['median_s']}s req={v['requests_median']} ok={v['valid_runs']}"
                for k, v in summary.items()
            )
            print(f"[{text}] {line}", flush=True)
    finally:
        sim.terminate()
        sim.wait(10)
    a.output.write_text(json.dumps(results, indent=2), encoding="utf-8")
    bad = [
        x
        for s in results["scenarios"]
        for rs in s["runs"].values()
        for x in rs  # type: ignore[attr-defined]
        if x["exit_code"] == 0 and not x["valid"]
    ]
    print(f"wrote {a.output}")
    if bad:
        raise SystemExit(f"INVALID: {len(bad)} completed run(s) incorrect or unreconciled")


if __name__ == "__main__":
    main()
