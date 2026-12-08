"""Discovery benchmark: what does `ingestflux tune` cost, what does it pick, and how do exports
at the tuned setting compare with AIMD?

Per scenario: one simulator process; `ingestflux tune` runs once (time and server-counted requests
recorded); then exports at the tuned fixed setting and with AIMD are interleaved, each verified
against the reference digest and reconciled with the simulator's counters.

    python benchmarks/run_tuning.py --label reject8 --output r.json
        --sim-args "--max-concurrency 8 --reject-overload"
"""

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from run import environment, http_json, one_run, summarize

from ingestflux_sim.dataset import DatasetSpec
from ingestflux_sim.reference import expected_digest

SHARING_OFF = {"cache.single_flight": "false", "cache.shared_max_entries": "0"}


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--records", type=int, default=1000)
    p.add_argument("--latency-ms", type=float, default=10.0)
    p.add_argument("--sim-args", default="")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--sample", type=int, default=200)
    p.add_argument("--trials", type=int, default=2)
    p.add_argument("--label", required=True)
    p.add_argument("--description-bytes", type=int, default=200)
    p.add_argument("--grpc", action="store_true", help="serve gRPC too; tune compares wires")
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    a.page_size, a.max_attempts = 500, 4

    spec = DatasetSpec(1, a.records, 50, a.description_bytes)
    ref_digest, ref_rows = expected_digest(spec)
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
            "--description-bytes",
            str(a.description_bytes),
            *shlex.split(a.sim_args),
            *(["--grpc-port", "0"] if a.grpc else []),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert sim.stdout is not None
    url = sim.stdout.readline().strip().rsplit(" ", 1)[-1]
    grpc_target = sim.stdout.readline().strip().rsplit(" ", 1)[-1] if a.grpc else ""
    extra = {"source.grpc_target": grpc_target} if grpc_target else {}
    try:
        with tempfile.TemporaryDirectory(prefix="ingestflux-tune-") as tmp:
            http_json(f"{url}/_sim/reset", "POST")
            cmd = [
                sys.executable,
                "-m",
                "ingestflux",
                "tune",
                "--sample",
                str(a.sample),
                "--trials",
                str(a.trials),
            ]
            for k, v in {
                "source.base_url": url,
                "source.allow_insecure_loopback": "true",
                "output.directory": tmp,
                **SHARING_OFF,
                **extra,
            }.items():
                cmd += ["--set", f"{k}={v}"]
            t0 = time.perf_counter()
            proc = subprocess.run(cmd, capture_output=True, text=True)
            tune_s = time.perf_counter() - t0
            server = http_json(f"{url}/_sim/stats")
            saved = (
                json.loads((Path(tmp) / "tuning.json").read_text()) if proc.returncode == 0 else {}
            )
            chosen = next(iter(saved.values()))["concurrency"] if saved else None
            chosen_wire = next(iter(saved.values())).get("wire", "json") if saved else "json"
            print(proc.stdout, proc.stderr, flush=True)
            variants: list[tuple[str, dict[str, str]]] = [
                (
                    "AIMD-json",
                    {
                        "run.adaptive": "true",
                        "run.concurrency": "4",
                        "source.wire": "json",
                        **SHARING_OFF,
                        **extra,
                    },
                ),
            ]
            if chosen:
                variants.insert(
                    0,
                    (
                        f"tuned-c{chosen}-{chosen_wire}",
                        {
                            "run.adaptive": "false",
                            "run.concurrency": str(chosen),
                            "source.wire": chosen_wire,
                            **SHARING_OFF,
                            **extra,
                        },
                    ),
                )
            runs: dict[str, list[dict[str, Any]]] = {label: [] for label, _ in variants}
            for rep in range(a.repeats):
                for label, sets in variants:
                    r = one_run(url, sets, a, Path(tmp) / f"out-{label}-{rep}")
                    if r["exit_code"] == 0:
                        correct = r["output_sha256"] == ref_digest and r["output_rows"] == ref_rows
                        reconciled = r["client_requests"] == r["server_requests"]
                        r.update(valid=correct and reconciled)
                    runs[label].append(r)
    finally:
        sim.terminate()
        sim.wait(10)
    result = {
        "environment": environment(),
        "command": sys.argv,
        "scenario": {
            "label": a.label,
            "records": a.records,
            "latency_ms": a.latency_ms,
            "sim_args": a.sim_args,
        },
        "tune": {
            "exit_code": proc.returncode,
            "chosen_wire": chosen_wire if saved else None,
            "wire_candidates": next(iter(saved.values())).get("wire_candidates", [])
            if saved
            else [],
            "seconds": round(tune_s, 3),
            "chosen": chosen,
            "server_requests": server["requests"].get("total", 0),
            "server_rejected": server["rejected"],
            "server_throttled": server["throttled"],
            "candidates": next(iter(saved.values()))["candidates"] if saved else [],
        },
        "exports": {
            label: {"summary": summarize(rs, a.records), "runs": rs} for label, rs in runs.items()
        },
    }
    bad = [r for rs in runs.values() for r in rs if r["exit_code"] == 0 and not r["valid"]]
    a.output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    t = result["tune"]
    print(
        f"[{a.label}] tune: chose {chosen} in {t['seconds']}s using {t['server_requests']} "
        f"requests (rejected {t['server_rejected']}, throttled {t['server_throttled']})"
    )
    for label, e in result["exports"].items():
        s = e["summary"]
        print(
            f"[{a.label}]   {label:<10} valid={s['valid_runs']}/{s['repeats']} "
            f"median={s.get('engine_wall_seconds_median')} retries={s.get('retries_median')}"
        )
    if bad:
        raise SystemExit("INVALID: completed run(s) incorrect or unreconciled")


if __name__ == "__main__":
    main()
