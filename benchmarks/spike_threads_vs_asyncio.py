"""ADR 0001 spike: same fetch workload, two execution models, equal concurrency.

Workload per record: GET detail, parse JSON, GET the linked resource, parse JSON. No engine,
no output: this isolates the I/O model. Measures wall time and client CPU time
(``time.process_time``) per run; the simulator runs in a separate process.

    python benchmarks/spike_threads_vs_asyncio.py --records 1000 --latency-ms 0 10
"""

from __future__ import annotations

import argparse
import asyncio
import http.client
import json
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from ingestflux_sim.dataset import record_id


def asyncio_run(base: str, ids: list[str], conc: int) -> int:
    async def main() -> int:
        sem = asyncio.Semaphore(conc)
        n = 0
        conn = aiohttp.TCPConnector(limit=conc)
        async with aiohttp.ClientSession(connector=conn) as s:

            async def one(rid: str) -> None:
                nonlocal n
                async with sem:
                    async with s.get(f"{base}/api/v1/records/{rid}") as r:
                        d = json.loads(await r.read())
                    async with s.get(d["owner"]["href"]) as r:
                        json.loads(await r.read())
                    n += 1

            await asyncio.gather(*(one(i) for i in ids))
        return n

    return asyncio.run(main())


def threads_run(base: str, ids: list[str], conc: int) -> int:
    u = urlsplit(base)
    local = threading.local()

    def get(path: str) -> Any:
        if not hasattr(local, "c"):
            local.c = http.client.HTTPConnection(u.hostname, u.port, timeout=30)
        local.c.request("GET", path)
        r = local.c.getresponse()
        return json.loads(r.read())

    def one(rid: str) -> None:
        d = get(f"/api/v1/records/{rid}")
        get(urlsplit(d["owner"]["href"]).path)

    with ThreadPoolExecutor(conc) as ex:
        list(ex.map(one, ids))
    return len(ids)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--records", type=int, default=1000)
    p.add_argument("--latency-ms", type=float, nargs="+", default=[0.0, 10.0])
    p.add_argument("--concurrency", type=int, nargs="+", default=[1, 16, 64])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    ids = [record_id(i) for i in range(a.records)]
    rows = []
    for lat in a.latency_ms:
        sim = subprocess.Popen(
            [sys.executable, "-m", "ingestflux_sim", "--port", "0", "--records",
             str(a.records), "--latency-ms", str(lat)],
            stdout=subprocess.PIPE, text=True,
        )  # fmt: skip
        assert sim.stdout is not None
        base = sim.stdout.readline().strip().rsplit(" ", 1)[-1]
        try:
            for c in a.concurrency:
                for name, fn in (
                    ("asyncio+aiohttp", asyncio_run),
                    ("threads+http.client", threads_run),
                ):
                    walls, cpus = [], []
                    for _ in range(a.repeats):
                        w0, c0 = time.perf_counter(), time.process_time()
                        assert fn(base, ids, c) == a.records
                        walls.append(time.perf_counter() - w0)
                        cpus.append(time.process_time() - c0)
                    med = round(statistics.median(walls), 3)
                    row = {"latency_ms": lat, "concurrency": c, "model": name,
                           "repeats": a.repeats, "wall_s_median": med,
                           "wall_s_min": round(min(walls), 3), "wall_s_max": round(max(walls), 3),
                           "client_cpu_s_median": round(statistics.median(cpus), 3)}  # fmt: skip
                    rows.append(row)
                    print(row, flush=True)
        finally:
            sim.terminate()
            sim.wait(10)
    if a.output:
        a.output.write_text(json.dumps({"command": sys.argv, "python": sys.version.split()[0],
                                        "results": rows}, indent=2), encoding="utf-8")  # fmt: skip


if __name__ == "__main__":
    main()
