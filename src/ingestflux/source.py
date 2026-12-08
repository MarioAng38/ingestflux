"""The adapter contract: everything the engine needs to know about a source, and nothing more.

An adapter turns one API into (a) a stream of pages of record references and (b) one flat output
row per reference. The engine owns ordering, validation, concurrency, caching and publication.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

from .errors import MalformedResponse
from .transport import Http

Scalar = str | int | float | bool | None


@dataclass(frozen=True)
class RecordRef:
    id: str
    revision: str  # opaque change marker; equality is the only operation the engine uses


@dataclass
class Page:
    refs: list[RecordRef]
    number: int | None = None  # 1-based page number, when the source exposes one
    snapshot: str | None = None  # snapshot/consistency token, when the source exposes one
    total: int | None = None  # declared total record count, when the source exposes one
    total_pages: int | None = None  # declared page count (needed for parallel pagination)


@dataclass
class Record:
    id: str
    revision: str
    row: dict[str, Scalar] = field(default_factory=dict)
    # Linked resources the row was built from: URL -> revision. The persistent cache reuses a
    # row only if every dependency still has the same revision (docs/decisions/0010).
    dependencies: dict[str, str] = field(default_factory=dict)


class Adapter(Protocol):
    name: str
    columns: tuple[str, ...]
    # True only if the source *contract* promises that a stable snapshot token identifies one
    # immutable dataset version. Never set this from observation alone.
    snapshot_tokens: bool

    def pages(self, http: Http) -> AsyncGenerator[Page, None]: ...

    async def fetch(self, http: Http, ref: RecordRef) -> Record: ...


# Optional capabilities, detected with getattr (docs/ADAPTERS.md):
#   version: str                      mapping version; bump when rows would change
#   async revalidate(http, url) -> str   current revision of a dependency (incremental reuse)
#   random_page_access: bool          the *contract* allows fetching page N directly ...
#   async fetch_page(http, n, snapshot) -> Page   ... pinned to a snapshot (parallel pages)


def field_of(obj: Any, key: str, typ: type | tuple[type, ...], where: str) -> Any:
    """Read a typed field from untrusted JSON, raising MalformedResponse instead of KeyError."""
    if not isinstance(obj, Mapping) or key not in obj:
        raise MalformedResponse(f"{where}: missing field {key!r}")
    value = obj[key]
    if not isinstance(value, typ) or (isinstance(value, bool) and typ is int):
        raise MalformedResponse(f"{where}: field {key!r} has unexpected type")
    return value
