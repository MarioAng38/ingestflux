from __future__ import annotations

import asyncio
import contextlib
import sys
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from aiohttp import web

from ingestflux.cli import make_adapter
from ingestflux.config import load_config
from ingestflux.engine import export
from ingestflux_sim.dataset import DatasetSpec
from ingestflux_sim.server import (
    STATE,
    Faults,
    SimState,
    build_app,
    serve,
    serve_grpc,
)


@pytest.fixture(scope="session", autouse=True)
def _precise_timers() -> None:
    """The in-process simulator sleeps for its simulated latency; default Windows timer
    granularity (~15.6 ms) would turn 2 ms into ~2-15 ms (see docs/BENCHMARKS.md)."""
    if sys.platform == "win32":
        import ctypes

        ctypes.windll.winmm.timeBeginPeriod(1)


@contextlib.contextmanager
def running_app(app: web.Application, grpc: bool = False) -> Iterator[str]:
    """Serve an aiohttp app on an ephemeral loopback port in a background thread (and, with
    ``grpc``, the simulator's gRPC front end on the same loop and state)."""
    loop = asyncio.new_event_loop()
    ready = threading.Event()
    box: dict[str, Any] = {}

    def run() -> None:
        asyncio.set_event_loop(loop)
        box["runner"], box["url"] = loop.run_until_complete(serve(app, "127.0.0.1", 0))
        if grpc:
            box["grpc"], _ = loop.run_until_complete(serve_grpc(app, "127.0.0.1", 0))
        ready.set()
        loop.run_forever()
        if grpc:
            loop.run_until_complete(box["grpc"].stop(None))
        loop.run_until_complete(box["runner"].cleanup())
        loop.close()

    th = threading.Thread(target=run, daemon=True)
    th.start()
    assert ready.wait(10), "server did not start"
    try:
        yield box["url"]
    finally:
        loop.call_soon_threadsafe(loop.stop)
        th.join(10)


@dataclass
class Sim:
    url: str
    state: SimState
    grpc_target: str = ""

    @property
    def spec(self) -> DatasetSpec:
        return self.state.spec


@pytest.fixture
def make_sim() -> Iterator[Callable[..., Sim]]:
    stack = contextlib.ExitStack()

    def make(
        records: int = 53, seed: int = 7, resources: int = 5, grpc: bool = False, **faults: Any
    ) -> Sim:
        app = build_app(DatasetSpec(seed, records, resources, 40), Faults(**faults))
        url = stack.enter_context(running_app(app, grpc))
        return Sim(url, app[STATE], app[STATE].grpc_target or "")

    with stack:
        yield make


def config_sets(url: str, out: Path, **extra: Any) -> dict[str, str]:
    sets = {
        "source.base_url": url,
        "source.allow_insecure_loopback": "true",
        "output.directory": str(out),
        "http.backoff_base_s": "0.01",  # keep retry tests fast; policy is tested separately
        # Tests assert fixed-limit semantics unless they opt into adaptive/auto explicitly.
        "run.adaptive": "false",
    }
    sets.update({k.replace("__", "."): str(v) for k, v in extra.items()})
    return sets


def run_export(url: str, out: Path, **extra: Any) -> dict[str, Any]:
    """In-process export. ``extra`` keys use ``section__key`` for ``section.key``."""
    cfg = load_config(None, config_sets(url, out, **extra), env={})
    return asyncio.run(export(cfg, make_adapter(cfg)))
