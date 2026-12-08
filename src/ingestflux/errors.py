"""Error taxonomy. Each class maps to a documented CLI exit code (docs/FAILURE_MODEL.md)."""

from __future__ import annotations


class IngestFluxError(Exception):
    exit_code = 1


class ConfigError(IngestFluxError):
    """Invalid configuration or usage. Never retried."""

    exit_code = 2


class SourceError(IngestFluxError):
    """The remote source failed or returned something unusable."""

    exit_code = 3

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class TransientSourceError(SourceError):
    """Timeouts, connection failures, 408/429/5xx: retried within the retry policy."""

    def __init__(
        self, message: str, status: int | None = None, retry_after: float | None = None
    ) -> None:
        super().__init__(message, status)
        self.retry_after = retry_after


class DeadlineExceeded(SourceError):
    """The run-level deadline (``run.deadline_s``) expired."""


class AuthError(SourceError):
    """401/403: credentials or authorization problem. Never retried."""


class MalformedResponse(SourceError):
    """Wrong content type, oversized body, invalid JSON or missing/invalid fields."""


class IntegrityError(IngestFluxError):
    """Completeness or consistency invariant violated (duplicates, gaps, drift, revision skew)."""

    exit_code = 4


class SnapshotExpired(IntegrityError):
    """The source's snapshot moved on during traversal. A traversal restart may succeed
    (``source.max_restarts``); the partial traversal is always discarded."""


class PublicationError(IngestFluxError):
    exit_code = 5


class LockBusy(PublicationError):
    """Another writer holds the output directory lock."""
