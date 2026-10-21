from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PlacementMap(_message.Message):
    __slots__ = ("version", "mode", "partition_to_shard", "centroids")
    class PartitionToShardEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: int
        value: str
        def __init__(self, key: _Optional[int] = ..., value: _Optional[str] = ...) -> None: ...
    VERSION_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    PARTITION_TO_SHARD_FIELD_NUMBER: _ClassVar[int]
    CENTROIDS_FIELD_NUMBER: _ClassVar[int]
    version: int
    mode: str
    partition_to_shard: _containers.ScalarMap[int, str]
    centroids: _containers.RepeatedCompositeFieldContainer[Centroid]
    def __init__(self, version: _Optional[int] = ..., mode: _Optional[str] = ..., partition_to_shard: _Optional[_Mapping[int, str]] = ..., centroids: _Optional[_Iterable[_Union[Centroid, _Mapping]]] = ...) -> None: ...

class Centroid(_message.Message):
    __slots__ = ("partition", "values")
    PARTITION_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    partition: int
    values: _containers.RepeatedScalarFieldContainer[float]
    def __init__(self, partition: _Optional[int] = ..., values: _Optional[_Iterable[float]] = ...) -> None: ...

class GetPlacementMapRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class MovePartitionRequest(_message.Message):
    __slots__ = ("partition", "to_shard")
    PARTITION_FIELD_NUMBER: _ClassVar[int]
    TO_SHARD_FIELD_NUMBER: _ClassVar[int]
    partition: int
    to_shard: str
    def __init__(self, partition: _Optional[int] = ..., to_shard: _Optional[str] = ...) -> None: ...

class MovePartitionResponse(_message.Message):
    __slots__ = ("new_version", "from_shard")
    NEW_VERSION_FIELD_NUMBER: _ClassVar[int]
    FROM_SHARD_FIELD_NUMBER: _ClassVar[int]
    new_version: int
    from_shard: str
    def __init__(self, new_version: _Optional[int] = ..., from_shard: _Optional[str] = ...) -> None: ...

class ClusterStatusRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class ClusterStatusResponse(_message.Message):
    __slots__ = ("placement_map_version", "replicas")
    PLACEMENT_MAP_VERSION_FIELD_NUMBER: _ClassVar[int]
    REPLICAS_FIELD_NUMBER: _ClassVar[int]
    placement_map_version: int
    replicas: _containers.RepeatedCompositeFieldContainer[ReplicaStatus]
    def __init__(self, placement_map_version: _Optional[int] = ..., replicas: _Optional[_Iterable[_Union[ReplicaStatus, _Mapping]]] = ...) -> None: ...

class ReplicaStatus(_message.Message):
    __slots__ = ("shard_id", "replica_id", "reachable", "min_applied_offset", "placement_map_version", "live_count", "tail_buffer_depth")
    SHARD_ID_FIELD_NUMBER: _ClassVar[int]
    REPLICA_ID_FIELD_NUMBER: _ClassVar[int]
    REACHABLE_FIELD_NUMBER: _ClassVar[int]
    MIN_APPLIED_OFFSET_FIELD_NUMBER: _ClassVar[int]
    PLACEMENT_MAP_VERSION_FIELD_NUMBER: _ClassVar[int]
    LIVE_COUNT_FIELD_NUMBER: _ClassVar[int]
    TAIL_BUFFER_DEPTH_FIELD_NUMBER: _ClassVar[int]
    shard_id: str
    replica_id: int
    reachable: bool
    min_applied_offset: int
    placement_map_version: int
    live_count: int
    tail_buffer_depth: int
    def __init__(self, shard_id: _Optional[str] = ..., replica_id: _Optional[int] = ..., reachable: bool = ..., min_applied_offset: _Optional[int] = ..., placement_map_version: _Optional[int] = ..., live_count: _Optional[int] = ..., tail_buffer_depth: _Optional[int] = ...) -> None: ...
