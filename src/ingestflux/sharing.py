"""Shared-resource fetching: single-flight deduplication + bounded LRU/TTL cache (in memory).

Two separate mechanisms, separately switchable for ablation:

* **single-flight** - concurrent lookups of one key share one in-flight upstream request.
* **completed cache** - successful results are kept (LRU, ``max_entries``, ``ttl_s``) for later
  lookups. Failures are never cached.

Semantics (each covered by tests/unit/test_sharing.py):

* The upstream fetch runs in its own task. A cancelled caller - leader or follower - only stops
  *waiting*; the fetch continues while anyone else still waits. When the last waiter leaves, the
  fetch is cancelled and forgotten, so a later lookup starts afresh instead of joining a dying task.
* An upstream failure (after the transport's own retries) is raised to every current waiter and
  not remembered: the next lookup tries again.
* Callers receive deep copies, so no caller can alter what another caller or the cache sees.
* ``aclose()`` cancels whatever is still in flight; the engine calls it on every exit path.
"""

from __future__ import annotations

import asyncio
import copy
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Hashable
from typing import Any

from .telemetry import Telemetry

Fetch = Callable[[], Awaitable[Any]]


class _Flight:
    __slots__ = ("task", "waiters")

    def __init__(self, task: asyncio.Task[Any]) -> None:
        self.task = task
        self.waiters = 0


class SharedCache:
    def __init__(
        self,
        telemetry: Telemetry,
        *,
        max_entries: int,
        ttl_s: float,
        single_flight: bool = True,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._c = telemetry.counters
        self._max = max_entries  # 0 disables the completed cache
        self._ttl = ttl_s
        self._single_flight = single_flight
        self._clock = clock
        self._done: OrderedDict[Hashable, tuple[float, Any]] = OrderedDict()
        self._flights: dict[Hashable, _Flight] = {}
        self._orphans: set[asyncio.Task[Any]] = set()  # flights started with single-flight off

    def __len__(self) -> int:
        return len(self._done)

    async def get(self, key: Hashable, fetch: Fetch) -> Any:
        hit = self._done.get(key)
        if hit is not None:
            if hit[0] > self._clock():
                self._done.move_to_end(key)
                self._c["shared_cache_hits"] += 1
                return copy.deepcopy(hit[1])
            del self._done[key]
            self._c["shared_cache_expired"] += 1

        flight = self._flights.get(key) if self._single_flight else None
        if flight is None:
            self._c["shared_cache_misses"] += 1
            flight = _Flight(asyncio.create_task(self._load(key, fetch)))
            if self._single_flight:
                self._flights[key] = flight
            else:
                self._orphans.add(flight.task)
                flight.task.add_done_callback(self._orphans.discard)
        else:
            self._c["single_flight_followers"] += 1
        flight.waiters += 1
        try:
            value = await asyncio.shield(flight.task)
        finally:
            flight.waiters -= 1
            if flight.waiters == 0 and not flight.task.done():
                # Nobody needs this result any more: stop the request and forget the flight now,
                # so a new lookup cannot attach itself to a task that is being cancelled.
                self._forget(key, flight.task)
                flight.task.cancel()
                self._c["single_flight_abandoned"] += 1
        return copy.deepcopy(value)

    async def _load(self, key: Hashable, fetch: Fetch) -> Any:
        task = asyncio.current_task()
        try:
            value = await fetch()
        finally:
            self._forget(key, task)
        if self._max > 0:
            self._done[key] = (self._clock() + self._ttl, value)
            self._done.move_to_end(key)
            while len(self._done) > self._max:
                self._done.popitem(last=False)
                self._c["shared_cache_evictions"] += 1
        return value

    def _forget(self, key: Hashable, task: asyncio.Task[Any] | None) -> None:
        flight = self._flights.get(key)
        if flight is not None and flight.task is task:
            del self._flights[key]

    def invalidate(self, key: Hashable) -> None:
        """Drop a completed entry. An in-flight request for the key is left alone."""
        if self._done.pop(key, None) is not None:
            self._c["shared_cache_invalidations"] += 1

    async def aclose(self) -> None:
        tasks = [f.task for f in self._flights.values()] + list(self._orphans)
        self._flights.clear()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
