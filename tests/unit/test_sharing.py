"""Single-flight + cache semantics, driven by events and a fake clock (no wall-clock sleeps)."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from aiohttp import web
from conftest import running_app

from ingestflux.sharing import SharedCache
from ingestflux.telemetry import Telemetry
from ingestflux.transport import Http


class Upstream:
    """A fake upstream whose responses the test releases explicitly."""

    def __init__(self) -> None:
        self.calls = 0
        self.cancelled = 0
        self.gate = asyncio.Event()
        self.fail: Exception | None = None

    async def fetch(self) -> Any:
        self.calls += 1
        try:
            await self.gate.wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        if self.fail:
            raise self.fail
        return {"n": self.calls, "tags": ["a"]}


async def spin(n: int = 50) -> None:
    for _ in range(n):
        await asyncio.sleep(0)


def make(**kw: Any) -> tuple[SharedCache, Telemetry]:
    t = Telemetry()
    opts = {"max_entries": 100, "ttl_s": 60.0}
    opts.update(kw)
    return SharedCache(t, **opts), t


def test_concurrent_lookups_share_one_request():
    async def go() -> None:
        cache, t = make()
        up = Upstream()
        waiters = [asyncio.create_task(cache.get("k", up.fetch)) for _ in range(20)]
        await spin()
        up.gate.set()
        results = await asyncio.gather(*waiters)
        assert up.calls == 1
        assert all(r == {"n": 1, "tags": ["a"]} for r in results)
        assert t.counters["single_flight_followers"] == 19
        assert t.counters["shared_cache_misses"] == 1
        assert await cache.get("k", up.fetch) == {"n": 1, "tags": ["a"]}  # completed cache
        assert t.counters["shared_cache_hits"] == 1 and up.calls == 1

    asyncio.run(go())


def test_callers_get_private_copies():
    async def go() -> None:
        cache, _ = make()
        up = Upstream()
        up.gate.set()
        a = await cache.get("k", up.fetch)
        a["tags"].append("mutated")
        assert await cache.get("k", up.fetch) == {"n": 1, "tags": ["a"]}

    asyncio.run(go())


def test_failure_reaches_all_waiters_and_is_not_cached():
    async def go() -> None:
        cache, _ = make()
        up = Upstream()
        up.fail = RuntimeError("upstream down")
        waiters = [asyncio.create_task(cache.get("k", up.fetch)) for _ in range(5)]
        await spin()
        up.gate.set()
        results = await asyncio.gather(*waiters, return_exceptions=True)
        assert all(isinstance(r, RuntimeError) for r in results)
        assert up.calls == 1
        up.fail = None
        assert await cache.get("k", up.fetch) == {"n": 2, "tags": ["a"]}  # retried, not cached
        assert up.calls == 2

    asyncio.run(go())


def test_cancelled_leader_does_not_cancel_shared_work():
    async def go() -> None:
        cache, t = make()
        up = Upstream()
        leader = asyncio.create_task(cache.get("k", up.fetch))
        await spin()
        follower = asyncio.create_task(cache.get("k", up.fetch))
        await spin()
        leader.cancel()
        await spin()
        assert up.cancelled == 0  # the follower still needs it
        up.gate.set()
        assert await follower == {"n": 1, "tags": ["a"]}
        assert leader.cancelled() and up.calls == 1
        assert t.counters["single_flight_abandoned"] == 0

    asyncio.run(go())


def test_last_waiter_leaving_cancels_and_forgets_the_request():
    async def go() -> None:
        cache, t = make()
        up = Upstream()
        a = asyncio.create_task(cache.get("k", up.fetch))
        b = asyncio.create_task(cache.get("k", up.fetch))
        await spin()
        a.cancel()
        b.cancel()
        await spin()
        assert up.cancelled == 1 and t.counters["single_flight_abandoned"] == 1
        # A new lookup must start fresh, not attach to the dying flight.
        up.gate.set()
        assert await cache.get("k", up.fetch) == {"n": 2, "tags": ["a"]}

    asyncio.run(go())


def test_lookup_in_the_abandonment_gap_starts_fresh():
    """One loop step after the last waiter left: the flight task has been *asked* to cancel but
    has not processed it yet. A new lookup must not join it, or it would receive a
    CancelledError it never asked for."""

    async def go() -> None:
        cache, _ = make()
        up = Upstream()
        a = asyncio.create_task(cache.get("k", up.fetch))
        await spin()
        a.cancel()
        await asyncio.sleep(0)  # a's cleanup runs and cancels the flight; the flight hasn't yet
        assert a.done() and up.cancelled == 0
        up.gate.set()
        assert await cache.get("k", up.fetch) == {"n": 2, "tags": ["a"]}

    asyncio.run(go())


def test_ttl_expiry_with_fake_clock():
    async def go() -> None:
        now = [100.0]
        cache, t = make(ttl_s=10.0, clock=lambda: now[0])
        up = Upstream()
        up.gate.set()
        await cache.get("k", up.fetch)
        now[0] = 109.9
        await cache.get("k", up.fetch)
        assert up.calls == 1
        now[0] = 110.1
        assert await cache.get("k", up.fetch) == {"n": 2, "tags": ["a"]}
        assert t.counters["shared_cache_expired"] == 1

    asyncio.run(go())


def test_lru_eviction_order():
    async def go() -> None:
        cache, t = make(max_entries=2)
        up = Upstream()
        up.gate.set()
        for k in ("a", "b"):
            await cache.get(k, up.fetch)
        await cache.get("a", up.fetch)  # touch a: b is now least recently used
        await cache.get("c", up.fetch)
        assert t.counters["shared_cache_evictions"] == 1
        calls = up.calls
        await cache.get("a", up.fetch)
        assert up.calls == calls  # a survived
        await cache.get("b", up.fetch)
        assert up.calls == calls + 1  # b was evicted

    asyncio.run(go())


def test_eviction_during_active_retrieval():
    async def go() -> None:
        cache, _ = make(max_entries=1)
        slow, fast = Upstream(), Upstream()
        fast.gate.set()
        w1 = asyncio.create_task(cache.get("slow", slow.fetch))
        await spin()
        await cache.get("fast", fast.fetch)  # fills the only slot while "slow" is in flight
        w2 = asyncio.create_task(cache.get("slow", slow.fetch))  # joins the flight
        await spin()
        slow.gate.set()
        assert await w1 == await w2 == {"n": 1, "tags": ["a"]}
        assert slow.calls == 1

    asyncio.run(go())


def test_ablation_switches():
    async def go() -> None:
        no_sf, _ = make(single_flight=False)
        up = Upstream()
        ws = [asyncio.create_task(no_sf.get("k", up.fetch)) for _ in range(5)]
        await spin()
        up.gate.set()
        await asyncio.gather(*ws)
        assert up.calls == 5  # every concurrent miss goes upstream

        sf_only, _ = make(max_entries=0)
        up2 = Upstream()
        up2.gate.set()
        await sf_only.get("k", up2.fetch)
        await sf_only.get("k", up2.fetch)
        assert up2.calls == 2  # nothing kept after completion

    asyncio.run(go())


def test_aclose_cancels_inflight_and_invalidate_drops_entries():
    async def go() -> None:
        cache, t = make()
        up = Upstream()
        w = asyncio.create_task(cache.get("k", up.fetch))
        await spin()
        await cache.aclose()
        with pytest.raises(asyncio.CancelledError):
            await w
        assert up.cancelled == 1
        done = Upstream()
        done.gate.set()
        await cache.get("x", done.fetch)
        cache.invalidate("x")
        await cache.get("x", done.fetch)
        assert done.calls == 2 and t.counters["shared_cache_invalidations"] == 1

    asyncio.run(go())


def test_cache_identity_separates_auth_scopes():
    """Same URL, different credentials: must never share a cached response."""
    hits = {"n": 0}

    async def handler(r: web.Request) -> web.Response:
        hits["n"] += 1
        return web.json_response({"who": r.headers.get("Authorization", "")})

    app = web.Application()
    app.router.add_get("/res", handler)

    async def go(base: str) -> None:
        t = Telemetry()
        shared = SharedCache(t, max_entries=10, ttl_s=60)
        opts = {"connect_timeout_s": 2.0, "read_timeout_s": 2.0, "max_response_bytes": 1000,
                "max_connections": 2, "allow_insecure_loopback": True}  # fmt: skip
        async with (
            Http(base, t, headers={"Authorization": "token-A"}, **opts) as a,  # type: ignore[arg-type]
            Http(base, t, headers={"Authorization": "token-B"}, **opts) as b,  # type: ignore[arg-type]
            Http(base, t, headers={"Authorization": "token-A"}, **opts) as a2,  # type: ignore[arg-type]
        ):
            for h in (a, b, a2):
                h.shared = shared
            assert a.scope != b.scope and a.scope == a2.scope
            assert "token" not in a.scope
            assert (await a.get_shared_json(base + "/res", "r"))["who"] == "token-A"
            assert (await b.get_shared_json(base + "/res", "r"))["who"] == "token-B"
            assert (await a2.get_shared_json(base + "/res", "r"))["who"] == "token-A"
        assert hits["n"] == 2  # A, B; a2 reused A's entry

    with running_app(app) as base:
        asyncio.run(go(base))
