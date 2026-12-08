"""Correctness-gated benchmark runner.

One simulator process per scenario (dataset x latency x server behaviour). Each run is a fresh
``ingestflux export`` process. *Variants* (named client configurations) are interleaved within
each repetition so slow drift of the machine affects all alike. A run counts only if its output
SHA-256 equals the independent reference digest and its per-kind request counts equal the
simulator's counters.

Variants:
  --concurrency 1 16        B0 (1) / B1 (N): fixed concurrency, shared-resource cache OFF
                            (the Phase 2 engine configuration)
  --variant LABEL:K=V,...   any configuration, e.g.
                            "B2-aimd:run.adaptive=true,run.concurrency=4,run.max_concurrency=64"

    python benchmarks/run.py --records 1000 --latency-ms 10 --concurrency 1 4 16 64 --repeats 5
    python benchmarks/run.py --latency-ms 10 --sim-args "--max-concurrency 8 --reject-overload" \
        --concurrency 8 64 --variant "B2:run.adaptive=true,run.concurrency=4"
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shlex
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any

from ingestflux_sim.dataset import GENERATOR_VERSION, DatasetSpec
from ingestflux_sim.reference import expected_digest


def http_json(url: str, method: str = "GET") -> Any:
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=30) as r:
        return json.load(r)


def environment() -> dict[str, Any]:
    return {
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
        "os": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "cpu_count": os.cpu_count(),
        "python": sys.version.split()[0],
        "implementation": platform.python_implementation(),
        "ingestflux": version("ingestflux"),
        "aiohttp": version("aiohttp"),
        "generator_version": GENERATOR_VERSION,
        "note": "client and simulator share one machine over loopback; latency is simulated",
    }


NO_SHARING = {"cache.single_flight": "false", "cache.shared_max_entries": "0"}
# B0/B1 are fixed-concurrency profiles; auto mode (the default) would resolve to AIMD.
FIXED = {"run.adaptive": "false"}


def variants(a: argparse.Namespace) -> list[tuple[str, dict[str, str]]]:
    out = []
    for c in a.concurrency or []:
        sets = {"run.concurrency": str(c), **FIXED, **NO_SHARING}
        # B0 is strictly one record at a time; B1 uses the default window (4 x concurrency).
        sets["run.window"] = "1" if c == 1 else str(a.window)
        out.append(("B0-c1" if c == 1 else f"B1-c{c}", sets))
    for v in a.variant or []:
        label, _, kvs = v.partition(":")
        sets = dict(kv.split("=", 1) for kv in kvs.split(",") if kv)
        out.append((label, sets))
    labels = [label for label, _ in out]
    if len(set(labels)) != len(labels) or not out:
        raise SystemExit("variants must be non-empty with unique labels")
    return out


def start_sim(spec: DatasetSpec, a: argparse.Namespace, latency: float) -> tuple[Any, str]:
    cmd = [
        sys.executable, "-m", "ingestflux_sim", "--port", "0",
        "--seed", str(spec.seed), "--records", str(spec.records),
        "--resources", str(spec.resources), "--description-bytes", str(spec.description_bytes),
        "--latency-ms", str(latency),
    ]  # fmt: skip
    if a.server_max_concurrency:
        cmd += ["--max-concurrency", str(a.server_max_concurrency)]
    if a.reject_overload:
        cmd.append("--reject-overload")
    cmd += shlex.split(a.sim_args or "")
    if getattr(a, "grpc", False):
        cmd += ["--grpc-port", "0"]
    sim = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True)
    assert sim.stdout is not None
    url = sim.stdout.readline().strip().rsplit(" ", 1)[-1]
    a.grpc_target = (
        sim.stdout.readline().strip().rsplit(" ", 1)[-1] if getattr(a, "grpc", False) else ""
    )
    return sim, url


def one_run(
    url: str, variant: dict[str, str], a: argparse.Namespace, out: Path, keep_output: bool = False
) -> dict[str, Any]:
    report = out.with_suffix(".json")
    sets = {
        "source.base_url": url,
        "source.allow_insecure_loopback": "true",
        "source.page_size": str(a.page_size),
        "output.directory": str(out),
        "http.max_attempts": str(a.max_attempts),
        **({"source.grpc_target": a.grpc_target} if getattr(a, "grpc_target", "") else {}),
        **variant,
    }
    cmd = [sys.executable, "-m", "ingestflux", "export", "--quiet", "--report", str(report)]
    for k, v in sets.items():
        cmd += ["--set", f"{k}={v}"]
    http_json(f"{url}/_sim/reset", "POST")
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True)
    process_seconds = time.perf_counter() - t0
    server = http_json(f"{url}/_sim/stats")
    if not keep_output:
        shutil.rmtree(out, ignore_errors=True)
    if proc.returncode != 0:
        return {
            "valid": False,
            "exit_code": proc.returncode,
            "error": proc.stderr.strip()[-500:],
            "server_requests": server["requests"],
            "server_rejected": server["rejected"],
            "server_throttled": server["throttled"],
        }
    m = json.loads(report.read_text(encoding="utf-8"))
    tel = m["telemetry"]
    return {
        "exit_code": 0,
        "engine_wall_seconds": m["wall_seconds"],
        "process_wall_seconds": round(process_seconds, 4),
        "client_requests": tel["http_requests"],
        "server_requests": server["requests"],
        "server_peak_inflight": server["peak_inflight"],
        "server_rejected": server["rejected"],
        "server_injected_delay": server["injected_delay"],
        "retries": tel["counters"].get("http_retries", 0),
        "bytes_received": tel["http_bytes_received"],
        "output_bytes": m["outputs"]["records.csv"]["bytes"],
        "output_sha256": m["outputs"]["records.csv"]["sha256"],
        "output_rows": m["outputs"]["records.csv"]["rows"],
        "peak_rss_bytes": tel["peak_rss_bytes"],
        "peaks": tel["peaks"],
        "latency_ms": tel["latency"],
        "timings_ms": tel["timings"],
        "consistency": m["consistency"],
        "incremental": m.get("incremental"),
        "server_throttled": server["throttled"],
        "wire": m.get("wire"),
        "client_wire_bytes": tel.get("wire_bytes_received"),
        "server_wire_bytes": server.get("wire_bytes", {}).get("total"),
        "client_cpu_s": m.get("cpu_seconds"),
        "server_cpu_s": server.get("process_cpu_s"),
        "shared": {
            k: tel["counters"].get(k, 0)
            for k in ("shared_cache_hits", "shared_cache_misses", "single_flight_followers")
        },
        "shared_requests_avoided": m["derived"]["shared_requests_avoided"],
        "aimd": {
            "decreases": tel["counters"].get("aimd_decreases", 0),
            "increases": tel["counters"].get("aimd_increases", 0),
            "same_event_ignored": tel["counters"].get("aimd_same_event_ignored", 0),
            "final_limit": m["concurrency"].get("final_limit"),
            "min_limit_seen": m["concurrency"].get("min_limit_seen"),
            "max_limit_seen": m["concurrency"].get("max_limit_seen"),
            "events": m["concurrency"].get("events", [])[:200],
        },
    }


def summarize(runs: list[dict[str, Any]], records: int) -> dict[str, Any]:
    ok = [r for r in runs if r["valid"]]
    if not ok:
        return {"repeats": len(runs), "valid_runs": 0}
    walls = [r["engine_wall_seconds"] for r in ok]
    med = statistics.median(walls)
    return {
        "repeats": len(runs),
        "valid_runs": len(ok),
        "engine_wall_seconds_median": med,
        "engine_wall_seconds_min": min(walls),
        "engine_wall_seconds_max": max(walls),
        "records_per_second_median": round(records / med, 1) if med else None,
        "requests_per_record": round(ok[0]["client_requests"]["total"] / records, 4)
        if records
        else None,
        "retries_median": statistics.median(r["retries"] for r in ok),
        "resource_requests_median": statistics.median(
            r["client_requests"].get("resource", 0) for r in ok
        ),
        "aimd_final_limit_median": statistics.median(r["aimd"]["final_limit"] or 0 for r in ok),
        "server_peak_inflight_max": max(r["server_peak_inflight"] for r in ok),
        "peak_rss_mib_median": round(statistics.median(r["peak_rss_bytes"] for r in ok) / 2**20, 1),
        "wire_bytes_per_record_median": round(
            statistics.median((r["server_wire_bytes"] or 0) for r in ok) / records, 1
        )
        if records
        else None,
        "client_cpu_s_median": statistics.median((r["client_cpu_s"] or 0) for r in ok),
        "server_cpu_s_median": statistics.median((r["server_cpu_s"] or 0) for r in ok),
    }


def run_scenario(spec: DatasetSpec, latency: float, a: argparse.Namespace, tmp: Path) -> list[Any]:
    t = time.perf_counter()
    ref_digest, ref_rows = expected_digest(spec)
    ref_seconds = round(time.perf_counter() - t, 3)
    vs = variants(a)
    sim, url = start_sim(spec, a, latency)
    runs: dict[str, list[dict[str, Any]]] = {label: [] for label, _ in vs}
    order = 0
    try:
        for rep in range(a.repeats):
            for label, sets in vs:  # interleaved
                r = one_run(url, sets, a, tmp / f"out-{order}")
                r["run_order"], r["repeat"] = order, rep
                order += 1
                if r["exit_code"] == 0:
                    correct = r["output_sha256"] == ref_digest and r["output_rows"] == ref_rows
                    reconciled = r["client_requests"] == r["server_requests"]
                    r.update(
                        output_matches_reference=correct,
                        requests_reconciled=reconciled,
                        valid=correct and reconciled,
                    )
                runs[label].append(r)
    finally:
        sim.terminate()
        sim.wait(10)
    scenarios = []
    for label, sets in vs:
        s = summarize(runs[label], spec.records)
        scenarios.append(
            {
                "variant": label,
                "client_sets": sets,
                "dataset": {
                    "seed": spec.seed,
                    "records": spec.records,
                    "resources": spec.resources,
                    "description_bytes": spec.description_bytes,
                },
                "simulation": {
                    "latency_ms_per_request": latency,
                    "server_max_concurrency": a.server_max_concurrency,
                    "server_rejects_overload": a.reject_overload,
                    "extra_sim_args": a.sim_args,
                },
                "client": {"page_size": a.page_size, "max_attempts": a.max_attempts},
                "persistent_cache": "none (Phase 4)",
                "reference": {
                    "sha256": ref_digest,
                    "rows": ref_rows,
                    "compute_seconds": ref_seconds,
                },
                "all_runs_valid": all(r["valid"] for r in runs[label]),
                "summary": s,
                "runs": runs[label],
            }
        )
        med = s.get("engine_wall_seconds_median")
        print(
            f"records={spec.records:>6} lat={latency:>4}ms sim=[{a.sim_args or ''}"
            f"{' cap=' + str(a.server_max_concurrency) if a.server_max_concurrency else ''}"
            f"{' R' if a.reject_overload else ''}] {label:<14} "
            f"valid={s['valid_runs']}/{s['repeats']}"
            + (
                f" median={med:.3f}s [{s['engine_wall_seconds_min']:.3f}.."
                f"{s['engine_wall_seconds_max']:.3f}] rec/s={s['records_per_second_median']}"
                f" req/rec={s['requests_per_record']} retries={s['retries_median']}"
                f" limit={s['aimd_final_limit_median'] or '-'} rss={s['peak_rss_mib_median']}MiB"
                f" B/rec={s['wire_bytes_per_record_median']} cpu c/s="
                f"{s['client_cpu_s_median']}/{s['server_cpu_s_median']}"
                if med
                else ""
            ),
            flush=True,
        )
    return scenarios


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--records", type=int, nargs="+", default=[1000])
    p.add_argument("--latency-ms", type=float, nargs="+", default=[0.0])
    p.add_argument("--concurrency", type=int, nargs="+", help="B0/B1 variants")
    p.add_argument("--variant", action="append", help="LABEL:section.key=value,...")
    p.add_argument("--sim-args", help="extra ingestflux-sim arguments, e.g. '--rate-limit-rps 200'")
    p.add_argument("--grpc", action="store_true", help="also serve gRPC; sets source.grpc_target")
    p.add_argument("--window", type=int, default=0, help="B1 window (0 = 4 x concurrency)")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--page-size", type=int, default=500)
    p.add_argument("--max-attempts", type=int, default=4)
    p.add_argument("--server-max-concurrency", type=int)
    p.add_argument("--reject-overload", action="store_true")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--resources", type=int, default=50)
    p.add_argument("--description-bytes", type=int, default=200)
    p.add_argument("--output", type=Path, help="results JSON path")
    a = p.parse_args()

    results: dict[str, Any] = {"environment": environment(), "command": sys.argv, "scenarios": []}
    with tempfile.TemporaryDirectory(prefix="ingestflux-bench-") as tmp:
        for records in a.records:
            for latency in a.latency_ms:
                spec = DatasetSpec(a.seed, records, a.resources, a.description_bytes)
                results["scenarios"] += run_scenario(spec, latency, a, Path(tmp))
    out = a.output or Path(__file__).parent / "results" / (
        f"bench-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}.json"
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"wrote {out}")
    # A failed export (non-zero exit) is a legitimate, reported outcome, e.g. under overload.
    # A *completed* run with wrong output or unreconciled counts invalidates the whole file.
    bad = [r for s in results["scenarios"] for r in s["runs"] if r["exit_code"] == 0
           and not r["valid"]]  # fmt: skip
    if bad:
        raise SystemExit(f"INVALID: {len(bad)} completed run(s) incorrect or unreconciled")


if __name__ == "__main__":
    main()
