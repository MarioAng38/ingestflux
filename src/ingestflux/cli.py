"""Command line interface. Exit codes: 0 ok, 1 unexpected, 2 config, 3 source (``tune``: no
acceptable candidate), 4 integrity, 5 publication/lock, 130 interrupted."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from . import tuning
from .config import Config, load_config
from .engine import available_wires, export, probe, source_key, validate, with_wire
from .errors import ConfigError, IngestFluxError, SourceError
from .source import Adapter


def make_adapter(cfg: Config) -> Adapter:
    if cfg.source.adapter == "synthetic":
        from .adapters.synthetic import SyntheticAdapter

        return SyntheticAdapter(cfg.source.page_size)
    raise ConfigError(f"unknown adapter {cfg.source.adapter!r} (available: synthetic)")


def _parse_sets(items: list[str]) -> dict[str, str]:
    out = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or "." not in key:
            raise ConfigError(f"--set expects section.key=value, got {item!r}")
        out[key.strip()] = value
    return out


def _summary(m: dict[str, Any]) -> str:
    tel = m["telemetry"]
    c, out = tel["counters"], m["outputs"]["records.csv"]
    lat = tel["latency"]
    lines = [
        f"generation   {m['generation']} (previous: {m['previous_generation'] or 'none'})",
        f"consistency  {m['consistency']}  snapshot={m['snapshot']}",
        f"records      discovered={c.get('discovered', 0)} unique={c.get('unique', 0)} "
        f"processed={c.get('processed', 0)} failed={c.get('failed', 0)} "
        f"published={c.get('published', 0)}",
        f"http         requests={tel['http_requests']} bytes_in={tel['http_bytes_received']} "
        f"on_wire={tel.get('wire_bytes_received')} wire={m.get('wire', {}).get('format')}",
        *(
            f"latency      {k}: p50={v['p50_ms']}ms p99={v['p99_ms']}ms (n={v['count']})"
            for k, v in lat.items()
        ),
        f"output       rows={out['rows']} bytes={out['bytes']} sha256={out['sha256']}",
        f"concurrency  {m['concurrency']['decision']}",
        f"runtime      {m['wall_seconds']}s  peak_rss={tel['peak_rss_bytes']}",
    ]
    return "\n".join(lines)


def _tune(a: argparse.Namespace) -> int:
    cfg = load_config(a.config, _parse_sets(a.set))
    try:
        cands = sorted({int(x) for x in a.candidates.split(",") if x.strip()})
    except ValueError:
        raise ConfigError(f"--candidates must be integers, got {a.candidates!r}") from None
    cands = [c for c in cands if 1 <= c <= cfg.run.max_concurrency]
    if not cands or a.sample < 1 or a.trials < 1:
        raise ConfigError("need >= 1 candidate within run.max_concurrency, --sample/--trials >= 1")
    adapter = make_adapter(cfg)
    key = source_key(cfg, adapter)
    offered = available_wires(cfg, adapter)
    if a.wires == "none":
        wires: list[str] = []
    elif a.wires:
        wires = [w.strip() for w in a.wires.split(",") if w.strip()]
        unknown = [w for w in wires if w not in offered]
        if unknown:
            raise ConfigError(f"--wires: not offered by this source: {', '.join(unknown)}")
    else:
        wires = offered
    # Stage 1 runs on the configured wire, or json when that is left to auto.
    ladder_cfg = with_wire(cfg, cfg.source.wire if cfg.source.wire != "auto" else "json")

    async def run_probe(conc: int, n: int) -> dict[str, Any]:
        return await probe(ladder_cfg, make_adapter(ladder_cfg), conc, n)

    async def run_wire_probe(wire: str, conc: int, n: int) -> dict[str, Any]:
        wcfg = with_wire(cfg, wire)
        return await probe(wcfg, make_adapter(wcfg), conc, n)

    def show(c: dict[str, Any]) -> None:
        state = "ok" if tuning.acceptable(c) else "rejected"
        print(
            f"  concurrency {c['concurrency']:>4}: {c['records_per_s']:>9.1f} rec/s  "
            f"retry rate {c['retry_rate']:.3f}  failures {c['failures']}  [{state}]"
            + (f"  {c['errors'][0]}" if c["errors"] else ""),
            flush=True,
        )

    print(
        f"tuning {key}: concurrency {cands} on {ladder_cfg.source.wire}, then wires {wires}; "
        f"{a.trials} trial(s) each, >= {a.sample} records"
    )
    result = asyncio.run(
        tuning.discover(
            run_probe, candidates=cands, sample=a.sample, trials=a.trials, progress=show
        )
    )
    if result["chosen"] is None:
        print(f"requests used: {result['requests_used']}")
        raise SourceError("no candidate completed without failures/excess retries; nothing saved")
    wire_result = None
    if len(wires) > 1:

        def show_wire(c: dict[str, Any]) -> None:
            state = "ok" if tuning.acceptable(c) else "rejected"
            print(
                f"  wire {c['wire']:<10}: {c['records_per_s']:>9.1f} rec/s  "
                f"{c['wire_bytes_per_record']:>8.1f} B/record  client cpu {c['client_cpu_s']:.3f}s"
                f"  [{state}]" + (f"  {c['errors'][0]}" if c["errors"] else ""),
                flush=True,
            )

        wire_result = asyncio.run(
            tuning.compare_wires(
                run_wire_probe,
                wires=wires,
                concurrency=result["chosen"],
                sample=a.sample,
                trials=a.trials,
                progress=show_wire,
            )
        )
    used = result["requests_used"] + (wire_result["requests_used"] if wire_result else 0)
    print(f"requests used: {used}")
    context = {"page_size": cfg.source.page_size, "single_flight": cfg.cache.single_flight,
               "shared_max_entries": cfg.cache.shared_max_entries, "sample": a.sample,
               "trials": a.trials}  # fmt: skip
    path = tuning.save(Path(cfg.output.directory), key, result, context, wire_result)
    chosen_wire = wire_result["chosen"] if wire_result else None
    print(
        f"chosen concurrency {result['chosen']}"
        + (f", wire {chosen_wire}" if chosen_wire else "")
        + f" -> saved to {path}"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="ingestflux", description="Reliable API ingestion engine.")
    sub = p.add_subparsers(dest="command", required=True)
    ex = sub.add_parser("export", help="fetch all records and publish a new generation")
    ex.add_argument("--config", type=Path)
    ex.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=VALUE")
    ex.add_argument("--report", type=Path, help="also write the manifest JSON here")
    ex.add_argument("--quiet", action="store_true")
    va = sub.add_parser("validate", help="re-verify the committed generation")
    va.add_argument("directory", type=Path)
    tu = sub.add_parser(
        "tune",
        help="discover an efficient fixed concurrency with short trial runs and save it",
        description="Runs non-publishing trial exports at increasing fixed concurrency, picks "
        "the smallest setting within 5%% of the best throughput without failures or excess "
        "retries, and saves it to <output.directory>/tuning.json. Auto mode (run.adaptive "
        "unset) then uses it. Uses real requests: do not tune against a public API.",
    )
    tu.add_argument("--config", type=Path)
    tu.add_argument("--set", action="append", default=[], metavar="SECTION.KEY=VALUE")
    tu.add_argument("--sample", type=int, default=200, help="records per trial (min 8 x conc.)")
    tu.add_argument("--trials", type=int, default=2, help="trials per candidate (median)")
    tu.add_argument("--candidates", default=",".join(map(str, tuning.DEFAULT_CANDIDATES)))
    tu.add_argument(
        "--wires",
        help="wire formats to compare at the chosen concurrency (default: all the source offers;"
        " 'none' skips the stage)",
    )
    a = p.parse_args(argv)

    try:
        if a.command == "export":
            cfg = load_config(a.config, _parse_sets(a.set))
            manifest = asyncio.run(export(cfg, make_adapter(cfg)))
            if a.report:
                a.report.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            if not a.quiet:
                print(_summary(manifest))
        elif a.command == "tune":
            return _tune(a)
        else:
            m = validate(a.directory)
            print(
                f"ok: {m['generation']} rows={m['outputs']['records.csv']['rows']} "
                f"consistency={m['consistency']}"
            )
        return 0
    except IngestFluxError as e:
        print(f"ingestflux: error: {type(e).__name__}: {e}", file=sys.stderr)
        return e.exit_code
    except KeyboardInterrupt:
        print("ingestflux: interrupted; previous generation left unchanged", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
