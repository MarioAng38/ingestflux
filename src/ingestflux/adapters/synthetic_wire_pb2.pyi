from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ListRequest(_message.Message):
    __slots__ = ("page", "page_size", "snapshot")
    PAGE_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    page: int
    page_size: int
    snapshot: str
    def __init__(self, page: _Optional[int] = ..., page_size: _Optional[int] = ..., snapshot: _Optional[str] = ...) -> None: ...

class ListItem(_message.Message):
    __slots__ = ("id", "revision", "updated_at")
    ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    id: str
    revision: int
    updated_at: str
    def __init__(self, id: _Optional[str] = ..., revision: _Optional[int] = ..., updated_at: _Optional[str] = ...) -> None: ...

class ListResponse(_message.Message):
    __slots__ = ("snapshot", "page", "page_size", "total_records", "total_pages", "items", "next_page")
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    PAGE_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    TOTAL_RECORDS_FIELD_NUMBER: _ClassVar[int]
    TOTAL_PAGES_FIELD_NUMBER: _ClassVar[int]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_FIELD_NUMBER: _ClassVar[int]
    snapshot: str
    page: int
    page_size: int
    total_records: int
    total_pages: int
    items: _containers.RepeatedCompositeFieldContainer[ListItem]
    next_page: int
    def __init__(self, snapshot: _Optional[str] = ..., page: _Optional[int] = ..., page_size: _Optional[int] = ..., total_records: _Optional[int] = ..., total_pages: _Optional[int] = ..., items: _Optional[_Iterable[_Union[ListItem, _Mapping]]] = ..., next_page: _Optional[int] = ...) -> None: ...

class RecordRequest(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str
    def __init__(self, id: _Optional[str] = ...) -> None: ...

class ResourceRef(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str
    def __init__(self, id: _Optional[str] = ...) -> None: ...

class RecordDetail(_message.Message):
    __slots__ = ("id", "revision", "updated_at", "title", "status", "priority", "tags", "owner", "description")
    ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    TITLE_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    PRIORITY_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    OWNER_FIELD_NUMBER: _ClassVar[int]
    DESCRIPTION_FIELD_NUMBER: _ClassVar[int]
    id: str
    revision: int
    updated_at: str
    title: str
    status: str
    priority: int
    tags: _containers.RepeatedScalarFieldContainer[str]
    owner: ResourceRef
    description: str
    def __init__(self, id: _Optional[str] = ..., revision: _Optional[int] = ..., updated_at: _Optional[str] = ..., title: _Optional[str] = ..., status: _Optional[str] = ..., priority: _Optional[int] = ..., tags: _Optional[_Iterable[str]] = ..., owner: _Optional[_Union[ResourceRef, _Mapping]] = ..., description: _Optional[str] = ...) -> None: ...

class ResourceRequest(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: str
    def __init__(self, id: _Optional[str] = ...) -> None: ...

class Resource(_message.Message):
    __slots__ = ("id", "revision", "name", "kind")
    ID_FIELD_NUMBER: _ClassVar[int]
    REVISION_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    id: str
    revision: int
    name: str
    kind: str
    def __init__(self, id: _Optional[str] = ..., revision: _Optional[int] = ..., name: _Optional[str] = ..., kind: _Optional[str] = ...) -> None: ...
