"""Adapter for the bundled deterministic simulator (``ingestflux-sim``).

Speaks either wire (ADR 0012): REST/JSON (optionally gzip, negotiated by the transport) or gRPC
(when the engine attached a gRPC client, ``source.wire = grpc``). Both paths normalise to the same
fields and produce byte-identical rows; only dependency keys differ (URL vs. gRPC resource key),
which is why the incremental cache identity includes the wire family.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any
from urllib.parse import quote, urlencode

from ..errors import MalformedResponse, SnapshotExpired, SourceError
from ..source import Page, Record, RecordRef, Scalar, field_of
from ..transport import Http

_MAX_ID_LEN = 256
_GRPC_DEP = "grpc:resource:"


def _check_id(rid: str, where: str) -> str:
    if not rid or len(rid) > _MAX_ID_LEN:
        raise MalformedResponse(f"{where}: invalid id")
    return rid


def _check_tags(tags: list[Any]) -> str:
    if not all(isinstance(t, str) and "|" not in t for t in tags):
        raise MalformedResponse("detail: tags must be strings without '|'")
    return "|".join(tags)


class SyntheticAdapter:
    name = "synthetic"
    columns: tuple[str, ...] = (
        "id",
        "revision",
        "updated_at",
        "title",
        "status",
        "priority",
        "tags",
        "owner_id",
        "owner_name",
        "description",
    )
    snapshot_tokens = True  # the simulator contract pins listings to a snapshot (410 on change)
    random_page_access = True  # ... and lets any page of a pinned snapshot be fetched directly
    version = "1"  # mapping version: bump when the row produced for a given input changes
    wires = ("json", "json-gzip", "grpc")  # grpc needs source.grpc_target
    grpc_service = "ingestflux.sim.v1.SyntheticRecords"

    def __init__(self, page_size: int) -> None:
        self.page_size = page_size

    # --- listing -------------------------------------------------------------------------------
    def _url(self, http: Http, page: int, snapshot: str | None = None) -> str:
        q: dict[str, object] = {"page": page, "page_size": self.page_size}
        if snapshot is not None:
            q["snapshot"] = snapshot
        return f"{http.base_url}/api/v1/records?" + urlencode(q)

    async def _rest_page(self, http: Http, url: str) -> tuple[Page, str | None]:
        try:
            body = await http.get_json(url, "list")
        except SourceError as e:
            if e.status == 410:
                raise SnapshotExpired("listing snapshot expired during traversal") from None
            raise
        refs = []
        for item in field_of(body, "items", list, "list"):
            rid = _check_id(field_of(item, "id", str, "list item"), "list item")
            refs.append(RecordRef(rid, str(field_of(item, "revision", int, "list item"))))
        page = Page(
            refs,
            field_of(body, "page", int, "list"),
            field_of(body, "snapshot", str, "list"),
            field_of(body, "total_records", int, "list"),
            field_of(body, "total_pages", int, "list"),
        )
        nxt = field_of(field_of(body, "links", dict, "list"), "next", (str, type(None)), "list")
        return page, nxt

    async def _grpc_page(self, http: Http, number: int, snapshot: str | None) -> tuple[Page, int]:
        from . import synthetic_wire_pb2 as pb

        req = pb.ListRequest(page=number, page_size=self.page_size, snapshot=snapshot or "")
        try:
            r = await http.grpc.unary("ListRecords", req, pb.ListResponse, "list")
        except SourceError as e:
            if e.status == 410:
                raise SnapshotExpired("listing snapshot expired during traversal") from None
            raise
        refs = [RecordRef(_check_id(i.id, "list item"), str(i.revision)) for i in r.items]
        return Page(refs, r.page, r.snapshot, r.total_records, r.total_pages), r.next_page

    async def pages(self, http: Http) -> AsyncGenerator[Page, None]:
        if http.grpc is not None:
            page, nxt = await self._grpc_page(http, 1, None)
            yield page
            while nxt:  # every further page pinned to the first page's snapshot
                p, nxt = await self._grpc_page(http, nxt, page.snapshot)
                yield p
            return
        url: str | None = self._url(http, 1)
        while url is not None:
            rest_page, url = await self._rest_page(http, url)
            yield rest_page

    async def fetch_page(self, http: Http, number: int, snapshot: str | None) -> Page:
        if http.grpc is not None:
            return (await self._grpc_page(http, number, snapshot))[0]
        return (await self._rest_page(http, self._url(http, number, snapshot)))[0]

    # --- linked resources ----------------------------------------------------------------------
    async def _grpc_resource(self, http: Http, uid: str) -> Any:
        from . import synthetic_wire_pb2 as pb

        g = http.grpc
        return await g.get_shared(
            ("GetResource", uid),
            lambda: g.unary("GetResource", pb.ResourceRequest(id=uid), pb.Resource, "resource"),
        )

    async def revalidate(self, http: Http, key: str) -> str:
        if key.startswith(_GRPC_DEP):
            return str((await self._grpc_resource(http, key[len(_GRPC_DEP) :])).revision)
        return str(field_of(await http.get_shared_json(key, "resource"), "revision", int, "res"))

    # --- records -------------------------------------------------------------------------------
    async def fetch(self, http: Http, ref: RecordRef) -> Record:
        if http.grpc is not None:
            return await self._fetch_grpc(http, ref)
        d = await http.get_json(
            f"{http.base_url}/api/v1/records/{quote(ref.id, safe='')}", "detail"
        )
        owner = field_of(d, "owner", dict, "detail")
        owner_id = field_of(owner, "id", str, "detail.owner")
        href = field_of(owner, "href", str, "detail.owner")
        res = await http.get_shared_json(href, "resource")
        if field_of(res, "id", str, "resource") != owner_id:
            raise MalformedResponse("resource id does not match the linking record")
        rid = field_of(d, "id", str, "detail")
        return self._record(
            {
                "id": rid,
                "revision": field_of(d, "revision", int, "detail"),
                "updated_at": field_of(d, "updated_at", str, "detail"),
                "title": field_of(d, "title", str, "detail"),
                "status": field_of(d, "status", str, "detail"),
                "priority": field_of(d, "priority", (int, type(None)), "detail"),
                "tags": _check_tags(field_of(d, "tags", list, "detail")),
                "owner_id": owner_id,
                "owner_name": field_of(res, "name", str, "resource"),
                "description": field_of(d, "description", str, "detail"),
            },
            href,
            field_of(res, "revision", int, "resource"),
        )

    async def _fetch_grpc(self, http: Http, ref: RecordRef) -> Record:
        from . import synthetic_wire_pb2 as pb

        d = await http.grpc.unary(
            "GetRecord", pb.RecordRequest(id=ref.id), pb.RecordDetail, "detail"
        )
        if not d.HasField("owner"):
            raise MalformedResponse("detail: missing owner")
        owner_id = _check_id(d.owner.id, "detail.owner")
        res = await self._grpc_resource(http, owner_id)
        if res.id != owner_id:
            raise MalformedResponse("resource id does not match the linking record")
        return self._record(
            {
                "id": _check_id(d.id, "detail"),
                "revision": d.revision,
                "updated_at": d.updated_at,
                "title": d.title,
                "status": d.status,
                "priority": d.priority if d.HasField("priority") else None,
                "tags": _check_tags(list(d.tags)),
                "owner_id": owner_id,
                "owner_name": res.name,
                "description": d.description,
            },
            _GRPC_DEP + owner_id,
            res.revision,
        )

    @staticmethod
    def _record(row: dict[str, Scalar], dep_key: str, dep_revision: int) -> Record:
        return Record(str(row["id"]), str(row["revision"]), row, {dep_key: str(dep_revision)})
