from vectorstore.v1 import admin_pb2 as _admin_pb2
from vectorstore.v1 import common_pb2 as _common_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ShardSearchRequest(_message.Message):
    __slots__ = ("namespace", "query", "k", "partitions", "min_offset", "ef_search")
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    QUERY_FIELD_NUMBER: _ClassVar[int]
    K_FIELD_NUMBER: _ClassVar[int]
    PARTITIONS_FIELD_NUMBER: _ClassVar[int]
    MIN_OFFSET_FIELD_NUMBER: _ClassVar[int]
    EF_SEARCH_FIELD_NUMBER: _ClassVar[int]
    namespace: str
    query: _containers.RepeatedScalarFieldContainer[float]
    k: int
    partitions: _containers.RepeatedScalarFieldContainer[int]
    min_offset: int
    ef_search: int
    def __init__(self, namespace: _Optional[str] = ..., query: _Optional[_Iterable[float]] = ..., k: _Optional[int] = ..., partitions: _Optional[_Iterable[int]] = ..., min_offset: _Optional[int] = ..., ef_search: _Optional[int] = ...) -> None: ...

class ShardSearchResponse(_message.Message):
    __slots__ = ("neighbors", "applied_offset", "partitions_searched", "from_tail_buffer")
    NEIGHBORS_FIELD_NUMBER: _ClassVar[int]
    APPLIED_OFFSET_FIELD_NUMBER: _ClassVar[int]
    PARTITIONS_SEARCHED_FIELD_NUMBER: _ClassVar[int]
    FROM_TAIL_BUFFER_FIELD_NUMBER: _ClassVar[int]
    neighbors: _containers.RepeatedCompositeFieldContainer[_common_pb2.Neighbor]
    applied_offset: int
    partitions_searched: _containers.RepeatedScalarFieldContainer[int]
    from_tail_buffer: bool
    def __init__(self, neighbors: _Optional[_Iterable[_Union[_common_pb2.Neighbor, _Mapping]]] = ..., applied_offset: _Optional[int] = ..., partitions_searched: _Optional[_Iterable[int]] = ..., from_tail_buffer: bool = ...) -> None: ...

class AppliedOffsetRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AppliedOffsetResponse(_message.Message):
    __slots__ = ("offset_by_partition", "min_applied_offset", "placement_map_version", "live_count", "tail_buffer_depth")
    class OffsetByPartitionEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: int
        value: int
        def __init__(self, key: _Optional[int] = ..., value: _Optional[int] = ...) -> None: ...
    OFFSET_BY_PARTITION_FIELD_NUMBER: _ClassVar[int]
    MIN_APPLIED_OFFSET_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_MAP_VERSION_FIELD_NUMBER: _ClassVar[int]
    LIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    TAIL_BUFFER_DEPTH_FIELD_NUMBER: _ClassVar[int]
    offset_by_partition: _containers.ScalarMap[int, int]
    min_applied_offset: int
    placement_map_version: int
    live_count: int
    tail_buffer_depth: int
    def __init__(self, offset_by_partition: _Optional[_Mapping[int, int]] = ..., min_applied_offset: _Optional[int] = ..., placement_map_version: _Optional[int] = ..., live_count: _Optional[int] = ..., tail_buffer_depth: _Optional[int] = ...) -> None: ...

class CheckpointRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class CheckpointResponse(_message.Message):
    __slots__ = ("dir", "offset_by_partition", "duration_us")
    class OffsetByPartitionEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: int
        value: int
        def __init__(self, key: _Optional[int] = ..., value: _Optional[int] = ...) -> None: ...
    DIR_FIELD_NUMBER: _ClassVar[int]
    OFFSET_BY_PARTITION_FIELD_NUMBER: _ClassVar[int]
    DURATION_US_FIELD_NUMBER: _ClassVar[int]
    dir: str
    offset_by_partition: _containers.ScalarMap[int, int]
    duration_us: int
    def __init__(self, dir: _Optional[str] = ..., offset_by_partition: _Optional[_Mapping[int, int]] = ..., duration_us: _Optional[int] = ...) -> None: ...

class SetPlacementMapResponse(_message.Message):
    __slots__ = ("version_in_force", "accepted")
    VERSION_IN_FORCE_FIELD_NUMBER: _ClassVar[int]
    ACCEPTED_FIELD_NUMBER: _ClassVar[int]
    version_in_force: int
    accepted: bool
    def __init__(self, version_in_force: _Optional[int] = ..., accepted: bool = ...) -> None: ...
