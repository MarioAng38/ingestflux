"""HTTP transport: one pooled session, a strict same-origin URL policy, bounded bodies.

Security boundary: every request URL - including links taken from API responses - must share the
origin (scheme, host, port) of the configured base URL. Redirects are never followed. Credentials
are attached only by this class, so they cannot leak to another origin.
"""

from __future__ import annotations

import asyncio
import email.utils
import hashlib
import ipaddress
import json
import random
import time
import zlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import TracebackType
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from . import __version__
from .errors import (
    AuthError,
    ConfigError,
    MalformedResponse,
    SourceError,
    TransientSourceError,
)
from .sharing import SharedCache
from .telemetry import Telemetry

_DEFAULT_PORTS = {"http": 80, "https": 443}
_TRANSIENT_STATUSES = {408, 429, 500, 502, 503, 504}

# observer(kind, sent_monotonic, latency_s, status, retry_after_s, congestion)
Observer = Callable[[str, float, float, int | None, float | None, bool], None]


def origin(url: str) -> tuple[str, str, int]:
    p = urlsplit(url)
    if p.scheme not in _DEFAULT_PORTS or not p.hostname:
        raise ValueError(f"not an absolute http(s) URL: {redact(url)}")
    return p.scheme, p.hostname.lower(), p.port or _DEFAULT_PORTS[p.scheme]


def redact(url: str) -> str:
    """Drop userinfo, query and fragment - they may carry tokens or record data."""
    p = urlsplit(url)
    host = p.hostname or ""
    return f"{p.scheme}://{host}{f':{p.port}' if p.port else ''}{p.path}"


def is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def check_base_url(url: str, allow_insecure_loopback: bool) -> None:
    try:
        scheme, host, _ = origin(url)
    except ValueError as e:
        raise ConfigError(str(e)) from None
    p = urlsplit(url)
    if p.username or p.password:
        raise ConfigError("credentials embedded in base_url are not allowed")
    if p.query or p.fragment:
        raise ConfigError("base_url must not contain a query or fragment")
    if scheme == "http" and not (allow_insecure_loopback and is_loopback(host)):
        raise ConfigError(
            "plain http is only allowed for loopback hosts with "
            "source.allow_insecure_loopback = true"
        )


@dataclass(frozen=True)
class RetryPolicy:
    """Retries are bounded three ways: per request (``max_attempts``), per run (a retry budget
    proportional to traffic, so a broad outage cannot multiply load), and by refusing waits longer
    than ``max_retry_after_s``. The run-level deadline (engine) bounds total time."""

    max_attempts: int = 4
    backoff_base_s: float = 0.25
    backoff_max_s: float = 10.0
    max_retry_after_s: float = 60.0
    budget_ratio: float = 0.1  # retries allowed per attempt issued so far ...
    budget_min: int = 10  # ... plus this many (engine raises it to >= concurrency ceiling + 1)


def parse_retry_after(value: str | None, now: float | None = None) -> float | None:
    """Retry-After is delta-seconds or an HTTP-date (RFC 9110 section 10.2.3)."""
    if value is None:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        return None
    return max(0.0, when.timestamp() - (time.time() if now is None else now))


class RetryingClient:
    """Protocol-independent request discipline shared by the REST and gRPC clients: bounded
    retries (ADR 0006), pacing, in-flight accounting, the congestion observer (ADR 0007) and the
    linked-resource sharing hook (ADR 0008). Subclasses implement one attempt."""

    def __init__(
        self,
        telemetry: Telemetry,
        retry: RetryPolicy | None,
        max_requests_per_s: float,
        scope: str,
    ) -> None:
        self._telemetry = telemetry
        self._retry = retry or RetryPolicy(max_attempts=1)
        self._rng = random.Random()  # noqa: S311 - jitter, not security
        self.scope = scope
        self.shared: SharedCache | None = None
        self.observer: Observer | None = None
        # Pacing: attempts are spaced >= 1/rate apart (0 = unpaced). This is how a provider's
        # *rate* limit is honoured; concurrency control alone cannot go below one request at a
        # time, which may still exceed the rate.
        self._interval = 1.0 / max_requests_per_s if max_requests_per_s > 0 else 0.0
        self._next_send = 0.0
        self._inflight = 0
        self._attempts = 0
        self._retries = 0

    async def _with_retries(self, kind: str, attempt: Callable[[], Awaitable[Any]]) -> Any:
        c = self._telemetry.counters
        n = 1
        while True:
            try:
                return await attempt()
            except TransientSourceError as e:
                delay, reason = self._retry_delay(e, n)
                if delay is None:
                    c[f"retry_gave_up_{reason}"] += 1
                    raise TransientSourceError(
                        f"{e} (gave up after {n} attempt(s): {reason})", e.status
                    ) from None
            n += 1
            self._retries += 1
            c["http_retries"] += 1
            await asyncio.sleep(delay)

    async def get_shared(self, key: tuple[Any, ...], fetch: Callable[[], Awaitable[Any]]) -> Any:
        """Deduplicated + cached lookup of a resource many records link to (ADR 0008). The key
        must identify the resource within this client; scope (credentials, representation) is
        added here."""
        if self.shared is None:
            return await fetch()
        return await self.shared.get((*key, self.scope), fetch)

    def _observe(
        self, kind: str, sent: float, start: float, status: int | None, ra: float | None, c: bool
    ) -> None:
        if self.observer is not None:
            self.observer(kind, sent, time.perf_counter() - start, status, ra, c)

    def _retry_delay(self, e: TransientSourceError, attempt: int) -> tuple[float | None, str]:
        p = self._retry
        if attempt >= p.max_attempts:
            return None, "max_attempts"
        if self._retries >= p.budget_min + p.budget_ratio * self._attempts:
            return None, "retry_budget"
        if e.retry_after is not None and e.retry_after > p.max_retry_after_s:
            return None, "retry_after_too_long"
        # Full jitter (uniform in [0, capped exponential]) de-synchronises clients.
        cap = min(p.backoff_max_s, p.backoff_base_s * 2 ** (attempt - 1))
        backoff = self._rng.uniform(0, cap)
        if e.retry_after is not None:
            self._telemetry.counters["retry_after_honoured"] += 1
            return max(backoff, e.retry_after), "ok"
        return backoff, "ok"

    async def _begin(self) -> tuple[float, float]:
        """Pace, then account one attempt in flight. Returns (sent monotonic, start perf)."""
        if self._interval:
            now = time.monotonic()
            slot = max(now, self._next_send)
            self._next_send = slot + self._interval  # reserve before awaiting: FIFO, no burst
            if slot > now:
                self._telemetry.counters["paced_waits"] += 1
                await asyncio.sleep(slot - now)
        self._attempts += 1
        self._inflight += 1
        self._telemetry.peak("http_inflight", self._inflight)
        return time.monotonic(), time.perf_counter()

    def _end(self) -> None:
        self._inflight -= 1


def gunzip_bounded(raw: bytes, limit: int, where: str) -> bytes:
    """Decompress gzip with a hard output cap (decompression-bomb guard)."""
    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
    try:
        out = d.decompress(raw, limit + 1)
    except zlib.error:
        raise MalformedResponse(f"{where}: invalid gzip body") from None
    if len(out) > limit or d.unconsumed_tail:
        raise MalformedResponse(f"response larger than {limit} bytes after decompression: {where}")
    if not d.eof:
        raise MalformedResponse(f"{where}: truncated gzip body")
    return out


class Http(RetryingClient):
    def __init__(
        self,
        base_url: str,
        telemetry: Telemetry,
        *,
        connect_timeout_s: float,
        read_timeout_s: float,
        max_response_bytes: int,
        max_connections: int,
        allow_insecure_loopback: bool = False,
        headers: dict[str, str] | None = None,
        retry: RetryPolicy | None = None,
        max_requests_per_s: float = 0.0,
        accept_gzip: bool = False,
    ) -> None:
        check_base_url(base_url, allow_insecure_loopback)
        self.base_url = base_url.rstrip("/")
        self._origin = origin(base_url)
        self._max_bytes = max_response_bytes
        self._timeout = aiohttp.ClientTimeout(
            total=None, sock_connect=connect_timeout_s, sock_read=read_timeout_s
        )
        self._max_connections = max_connections
        self._headers = {
            "User-Agent": f"ingestflux/{__version__}",
            "Accept": "application/json",
            # Explicit either way (aiohttp would otherwise advertise gzip, deflate and br).
            "Accept-Encoding": "gzip" if accept_gzip else "identity",
            **(headers or {}),
        }
        # Cache identity must separate security contexts and representations: every session
        # header (Authorization, Accept, API version, ...) is folded into a scope fingerprint.
        # Only the hash is kept, never the header values.
        scope = repr(sorted((k.lower(), v) for k, v in self._headers.items())).encode()
        super().__init__(
            telemetry, retry, max_requests_per_s, hashlib.sha256(scope).hexdigest()[:16]
        )
        self.grpc: Any = None  # a GrpcClient when source.wire = "grpc" (wire_grpc.py)
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> Http:
        self._session = aiohttp.ClientSession(
            timeout=self._timeout,
            connector=aiohttp.TCPConnector(limit=self._max_connections),
            headers=self._headers,
            trust_env=False,  # no implicit proxies / netrc credentials
            auto_decompress=False,  # we decompress ourselves: exact wire bytes + bounded output
        )
        return self

    async def __aexit__(
        self, et: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._session is not None:
            await self._session.close()

    def check_url(self, url: str) -> None:
        try:
            same = origin(url) == self._origin
        except ValueError:
            same = False
        if not same:
            raise MalformedResponse(f"refusing URL outside the source origin: {redact(url)}")

    async def get_json(self, url: str, kind: str) -> Any:
        """GET ``url`` and return parsed JSON, retrying transient failures within the policy.
        ``kind`` labels telemetry (list, detail, ...)."""
        self.check_url(url)
        return await self._with_retries(kind, lambda: self._attempt(url, kind))

    async def get_shared_json(self, url: str, kind: str) -> Any:
        """Like ``get_json`` for resources many records link to: deduplicated and cached when a
        SharedCache is attached (ADR 0008). Key = (origin, exact URL, header scope)."""
        self.check_url(url)
        return await self.get_shared((self._origin, url), lambda: self.get_json(url, kind))

    async def _attempt(self, url: str, kind: str) -> Any:
        assert self._session is not None, "use 'async with Http(...)'"
        status: int | None = None
        raw = b""
        body = b""
        retry_after: str | None = None
        encoding = "identity"
        sent, start = await self._begin()
        try:
            async with self._session.get(url, allow_redirects=False) as resp:
                status = resp.status
                retry_after = resp.headers.get("Retry-After")
                encoding = resp.headers.get("Content-Encoding", "identity").strip().lower()
                raw = await self._read_bounded(resp, url)
                content_type = resp.content_type
        except TimeoutError:
            self._observe(kind, sent, start, None, None, True)
            raise TransientSourceError(f"{kind}: timeout for {redact(url)}") from None
        except aiohttp.ClientError as e:
            self._observe(kind, sent, start, None, None, True)
            raise TransientSourceError(
                f"{kind}: connection error for {redact(url)}: {type(e).__name__}"
            ) from None
        finally:
            self._end()
            if encoding in ("gzip", "x-gzip") and raw:
                try:
                    body = gunzip_bounded(raw, self._max_bytes, redact(url))
                finally:
                    self._telemetry.request(
                        kind, status, time.perf_counter() - start, len(body), len(raw)
                    )
            else:
                body = raw
                self._telemetry.request(kind, status, time.perf_counter() - start, len(raw))
        if encoding not in ("identity", "gzip", "x-gzip"):
            raise MalformedResponse(f"{kind}: unsupported Content-Encoding {encoding!r}", status)

        # (Cancellation and our own size-limit errors never reach here: not congestion signals.)
        assert status is not None
        transient = status in _TRANSIENT_STATUSES
        ra = parse_retry_after(retry_after) if transient else None
        self._observe(kind, sent, start, status, ra, transient)
        where = f"{kind}: HTTP {status} for {redact(url)}"
        if 300 <= status < 400:
            raise SourceError(f"{where} (redirects are not followed)", status)
        if status in (401, 403):
            raise AuthError(where, status)
        if transient:
            raise TransientSourceError(where, status, ra)
        if status != 200:
            raise SourceError(where, status)
        if content_type != "application/json" and not content_type.endswith("+json"):
            raise MalformedResponse(f"{kind}: unexpected content type {content_type!r}", status)
        try:
            return json.loads(body)
        except (ValueError, RecursionError):
            raise MalformedResponse(f"{kind}: invalid JSON from {redact(url)}", status) from None

    async def _read_bounded(self, resp: aiohttp.ClientResponse, url: str) -> bytes:
        """Read the body as it arrived on the wire (possibly compressed), capped."""
        limit = self._max_bytes
        if resp.content_length is not None and resp.content_length > limit:
            raise MalformedResponse(f"response larger than {limit} bytes: {redact(url)}")
        buf = bytearray()
        async for chunk in resp.content.iter_chunked(64 * 1024):
            buf += chunk
            if len(buf) > limit:
                raise MalformedResponse(f"response larger than {limit} bytes: {redact(url)}")
        return bytes(buf)
