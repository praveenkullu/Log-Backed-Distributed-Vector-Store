from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ConfigureRequest(_message.Message):
    __slots__ = ("dim", "metric", "m", "ef_construction", "max_elements")
    DIM_FIELD_NUMBER: _ClassVar[int]
    METRIC_FIELD_NUMBER: _ClassVar[int]
    M_FIELD_NUMBER: _ClassVar[int]
    EF_CONSTRUCTION_FIELD_NUMBER: _ClassVar[int]
    MAX_ELEMENTS_FIELD_NUMBER: _ClassVar[int]
    dim: int
    metric: str
    m: int
    ef_construction: int
    max_elements: int
    def __init__(self, dim: _Optional[int] = ..., metric: _Optional[str] = ..., m: _Optional[int] = ..., ef_construction: _Optional[int] = ..., max_elements: _Optional[int] = ...) -> None: ...

class ConfigureResponse(_message.Message):
    __slots__ = ("instance_id",)
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    def __init__(self, instance_id: _Optional[str] = ...) -> None: ...

class SidecarAddBatchRequest(_message.Message):
    __slots__ = ("instance_id", "namespace", "ids", "vectors")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    IDS_FIELD_NUMBER: _ClassVar[int]
    VECTORS_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    namespace: str
    ids: _containers.RepeatedScalarFieldContainer[int]
    vectors: bytes
    def __init__(self, instance_id: _Optional[str] = ..., namespace: _Optional[str] = ..., ids: _Optional[_Iterable[int]] = ..., vectors: _Optional[bytes] = ...) -> None: ...

class SidecarAddBatchResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SidecarMarkDeleteRequest(_message.Message):
    __slots__ = ("instance_id", "namespace", "id")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    namespace: str
    id: int
    def __init__(self, instance_id: _Optional[str] = ..., namespace: _Optional[str] = ..., id: _Optional[int] = ...) -> None: ...

class SidecarMarkDeleteResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SidecarSearchRequest(_message.Message):
    __slots__ = ("instance_id", "namespace", "query", "k", "ef_search")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    K_FIELD_NUMBER: _ClassVar[int]
    EF_SEARCH_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    namespace: str
    query: bytes
    k: int
    ef_search: int
    def __init__(self, instance_id: _Optional[str] = ..., namespace: _Optional[str] = ..., query: _Optional[bytes] = ..., k: _Optional[int] = ..., ef_search: _Optional[int] = ...) -> None: ...

class SidecarSearchResponse(_message.Message):
    __slots__ = ("ids", "distances")
    IDS_FIELD_NUMBER: _ClassVar[int]
    DISTANCES_FIELD_NUMBER: _ClassVar[int]
    ids: _containers.RepeatedScalarFieldContainer[int]
    distances: _containers.RepeatedScalarFieldContainer[float]
    def __init__(self, ids: _Optional[_Iterable[int]] = ..., distances: _Optional[_Iterable[float]] = ...) -> None: ...

class SidecarSearchManyRequest(_message.Message):
    __slots__ = ("instance_id", "namespaces", "query", "k", "ef_search")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    NAMESPACES_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    K_FIELD_NUMBER: _ClassVar[int]
    EF_SEARCH_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    namespaces: _containers.RepeatedScalarFieldContainer[str]
    query: bytes
    k: int
    ef_search: int
    def __init__(self, instance_id: _Optional[str] = ..., namespaces: _Optional[_Iterable[str]] = ..., query: _Optional[bytes] = ..., k: _Optional[int] = ..., ef_search: _Optional[int] = ...) -> None: ...

class SidecarSearchManyResponse(_message.Message):
    __slots__ = ("results",)
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[SidecarSearchResponse]
    def __init__(self, results: _Optional[_Iterable[_Union[SidecarSearchResponse, _Mapping]]] = ...) -> None: ...

class SidecarStatsRequest(_message.Message):
    __slots__ = ("instance_id",)
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    def __init__(self, instance_id: _Optional[str] = ...) -> None: ...

class SidecarStatsResponse(_message.Message):
    __slots__ = ("live", "tombstoned", "capacity", "dim")
    LIVE_FIELD_NUMBER: _ClassVar[int]
    TOMBSTONED_FIELD_NUMBER: _ClassVar[int]
    CAPACITY_FIELD_NUMBER: _ClassVar[int]
    DIM_FIELD_NUMBER: _ClassVar[int]
    live: int
    tombstoned: int
    capacity: int
    dim: int
    def __init__(self, live: _Optional[int] = ..., tombstoned: _Optional[int] = ..., capacity: _Optional[int] = ..., dim: _Optional[int] = ...) -> None: ...

class SidecarSnapshotRequest(_message.Message):
    __slots__ = ("instance_id", "dir")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    DIR_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    dir: str
    def __init__(self, instance_id: _Optional[str] = ..., dir: _Optional[str] = ...) -> None: ...

class SidecarSnapshotResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class SidecarLoadRequest(_message.Message):
    __slots__ = ("instance_id", "dir")
    INSTANCE_ID_FIELD_NUMBER: _ClassVar[int]
    DIR_FIELD_NUMBER: _ClassVar[int]
    instance_id: str
    dir: str
    def __init__(self, instance_id: _Optional[str] = ..., dir: _Optional[str] = ...) -> None: ...

class SidecarLoadResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...
