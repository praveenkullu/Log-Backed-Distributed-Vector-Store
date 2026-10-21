from vectorstore.v1 import common_pb2 as _common_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class SearchRequest(_message.Message):
    __slots__ = ("namespace", "query", "k", "min_offset", "min_coverage", "ef_search")
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    K_FIELD_NUMBER: _ClassVar[int]
    MIN_OFFSET_FIELD_NUMBER: _ClassVar[int]
    MIN_COVERAGE_FIELD_NUMBER: _ClassVar[int]
    EF_SEARCH_FIELD_NUMBER: _ClassVar[int]
    namespace: str
    query: _containers.RepeatedScalarFieldContainer[float]
    k: int
    min_offset: int
    min_coverage: float
    ef_search: int
    def __init__(self, namespace: _Optional[str] = ..., query: _Optional[_Iterable[float]] = ..., k: _Optional[int] = ..., min_offset: _Optional[int] = ..., min_coverage: _Optional[float] = ..., ef_search: _Optional[int] = ...) -> None: ...

class SearchResponse(_message.Message):
    __slots__ = ("neighbors", "coverage", "missing_partitions", "degraded", "shards_touched", "placement_map_version")
    NEIGHBORS_FIELD_NUMBER: _ClassVar[int]
    COVERAGE_FIELD_NUMBER: _ClassVar[int]
    MISSING_PARTITIONS_FIELD_NUMBER: _ClassVar[int]
    DEGRADED_FIELD_NUMBER: _ClassVar[int]
    SHARDS_TOUCHED_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_MAP_VERSION_FIELD_NUMBER: _ClassVar[int]
    neighbors: _containers.RepeatedCompositeFieldContainer[_common_pb2.Neighbor]
    coverage: float
    missing_partitions: _containers.RepeatedScalarFieldContainer[int]
    degraded: bool
    shards_touched: int
    placement_map_version: int
    def __init__(self, neighbors: _Optional[_Iterable[_Union[_common_pb2.Neighbor, _Mapping]]] = ..., coverage: _Optional[float] = ..., missing_partitions: _Optional[_Iterable[int]] = ..., degraded: bool = ..., shards_touched: _Optional[int] = ..., placement_map_version: _Optional[int] = ...) -> None: ...

class CoverageDetail(_message.Message):
    __slots__ = ("coverage", "min_coverage", "missing_partitions")
    COVERAGE_FIELD_NUMBER: _ClassVar[int]
    MIN_COVERAGE_FIELD_NUMBER: _ClassVar[int]
    MISSING_PARTITIONS_FIELD_NUMBER: _ClassVar[int]
    coverage: float
    min_coverage: float
    missing_partitions: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, coverage: _Optional[float] = ..., min_coverage: _Optional[float] = ..., missing_partitions: _Optional[_Iterable[int]] = ...) -> None: ...
