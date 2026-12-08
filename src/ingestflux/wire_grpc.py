"""gRPC client with the same request discipline as the REST client (ADR 0012).

Unary calls only. Retries, the retry budget, pacing, in-flight accounting, the AIMD observer
and linked-resource sharing come from ``RetryingClient``; gRPC's own retry machinery is switched
off so there is exactly one retry policy. Status codes are mapped onto the HTTP statuses the rest
of the engine already classifies, so telemetry and congestion signals mean the same on both wires.

Requires the optional ``grpc`` extra (``pip install ingestflux[grpc]``).
"""

from __future__ import annotations

import hashlib
import time
from types import TracebackType
from typing import Any

from .errors import AuthError, ConfigError, MalformedResponse, SourceError, TransientSourceError
from .telemetry import Telemetry
from .transport import RetryingClient, RetryPolicy, is_loopback, parse_retry_after

try:
    import grpc
    from google.protobuf.message import DecodeError
    from grpc import aio as grpc_aio
except ImportError:  # pragma: no cover - exercised only without the extra
    grpc = None

# gRPC status -> the HTTP status with the same meaning for our policies. DEADLINE_EXCEEDED is
# handled as a timeout (no status), exactly like an HTTP read timeout.
_STATUS: dict[str, int] = {
    "OK": 200,
    "NOT_FOUND": 404,
    "PERMISSION_DENIED": 403,
    "UNAUTHENTICATED": 401,
    "RESOURCE_EXHAUSTED": 429,
    "UNAVAILABLE": 503,
    "INTERNAL": 500,
    "FAILED_PRECONDITION": 412,
    "INVALID_ARGUMENT": 400,
    "ABORTED": 409,
    "UNIMPLEMENTED": 501,
}
_TRANSIENT = {429, 500, 503}


def check_target(target: str, allow_insecure_loopback: bool) -> tuple[str, bool]:
    """``host:port`` -> (target, insecure). Plaintext only to loopback with the local-test switch;
    everything else uses TLS with the platform trust store."""
    host, sep, port = target.rpartition(":")
    host = host.strip("[]")
    if not sep or not host or not port.isdigit():
        raise ConfigError(f"source.grpc_target must be host:port, got {target!r}")
    insecure = allow_insecure_loopback and is_loopback(host)
    return target, insecure


class GrpcClient(RetryingClient):
    def __init__(
        self,
        target: str,
        service: str,
        telemetry: Telemetry,
        *,
        timeout_s: float,
        max_response_bytes: int,
        allow_insecure_loopback: bool = False,
        retry: RetryPolicy | None = None,
        max_requests_per_s: float = 0.0,
        metadata: tuple[tuple[str, str], ...] = (),
    ) -> None:
        if grpc is None:
            raise ConfigError(
                "source.wire = grpc needs the optional extra: pip install ingestflux[grpc]"
            )
        self.target, self._insecure = check_target(target, allow_insecure_loopback)
        self._service = service
        self._timeout = timeout_s
        self._max_bytes = max_response_bytes
        self._metadata = metadata
        self._channel: Any = None
        self._calls: dict[str, Any] = {}
        # Credentials travel as metadata; fold them into the cache scope like HTTP headers.
        scope = repr(("grpc", target, sorted(metadata))).encode()
        super().__init__(
            telemetry, retry, max_requests_per_s, hashlib.sha256(scope).hexdigest()[:16]
        )

    async def __aenter__(self) -> GrpcClient:
        options = [
            ("grpc.max_receive_message_length", self._max_bytes),
            ("grpc.enable_retries", 0),  # one retry policy: ours
        ]
        if self._insecure:
            self._channel = grpc_aio.insecure_channel(self.target, options=options)
        else:
            creds = grpc.ssl_channel_credentials()
            self._channel = grpc_aio.secure_channel(self.target, creds, options=options)
        return self

    async def __aexit__(
        self, et: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        if self._channel is not None:
            await self._channel.close()

    async def unary(self, method: str, request: Any, response_type: Any, kind: str) -> Any:
        return await self._with_retries(
            kind, lambda: self._attempt(method, request, response_type, kind)
        )

    def _call(self, method: str) -> Any:
        call = self._calls.get(method)
        if call is None:
            # Raw bytes in, decoded by us: grpc.aio swallows deserializer exceptions (logs them and
            # returns None), so a malformed message must be detected here, not inside grpc.
            call = self._channel.unary_unary(
                f"/{self._service}/{method}",
                request_serializer=lambda m: m.SerializeToString(),
                response_deserializer=None,
            )
            self._calls[method] = call
        return call

    async def _attempt(self, method: str, request: Any, response_type: Any, kind: str) -> Any:
        assert self._channel is not None, "use 'async with GrpcClient(...)'"
        status: int | None = None
        size = 0
        sent, start = await self._begin()
        where = f"{kind}: gRPC {method}"
        try:
            raw = await self._call(method)(request, timeout=self._timeout, metadata=self._metadata)
            size = len(raw)
            status = 200
        except grpc_aio.AioRpcError as e:
            code = e.code().name
            details = e.details() or ""
            if code == "DEADLINE_EXCEEDED":
                self._observe(kind, sent, start, None, None, True)
                raise TransientSourceError(f"{where}: timeout") from None
            if code == "RESOURCE_EXHAUSTED" and "larger than max" in details:
                raise MalformedResponse(
                    f"{where}: response larger than {self._max_bytes} bytes"
                ) from None
            status = _STATUS.get(code, 400)
            if code == "FAILED_PRECONDITION" and details == "snapshot_expired":
                status = 410
            ra = None
            transient = status in _TRANSIENT
            if transient:
                trailing = dict(e.trailing_metadata() or ())
                ra = parse_retry_after(trailing.get("retry-after"))
            self._observe(kind, sent, start, status, ra, transient)
            msg_text = f"{where}: {code} ({status}) {details[:120]}"
            if status in (401, 403):
                raise AuthError(msg_text, status) from None
            if transient:
                raise TransientSourceError(msg_text, status, ra) from None
            raise SourceError(msg_text, status) from None
        finally:
            self._end()
            self._telemetry.request(kind, status, time.perf_counter() - start, size)
        self._observe(kind, sent, start, 200, None, False)
        try:
            return response_type.FromString(raw)
        except DecodeError:
            raise MalformedResponse(f"{where}: undecodable {response_type.__name__}", 200) from None
