from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Vector(_message.Message):
    __slots__ = ("namespace", "id", "values")
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    namespace: str
    id: int
    values: _containers.RepeatedScalarFieldContainer[float]
    def __init__(self, namespace: _Optional[str] = ..., id: _Optional[int] = ..., values: _Optional[_Iterable[float]] = ...) -> None: ...

class Neighbor(_message.Message):
    __slots__ = ("id", "distance", "partition")
    ID_FIELD_NUMBER: _ClassVar[int]
    DISTANCE_FIELD_NUMBER: _ClassVar[int]
    PARTITION_FIELD_NUMBER: _ClassVar[int]
    id: int
    distance: float
    partition: int
    def __init__(self, id: _Optional[int] = ..., distance: _Optional[float] = ..., partition: _Optional[int] = ...) -> None: ...

class HealthRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class HealthResponse(_message.Message):
    __slots__ = ("status", "service_id", "detail")
    class Status(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        STATUS_UNSPECIFIED: _ClassVar[HealthResponse.Status]
        SERVING: _ClassVar[HealthResponse.Status]
        NOT_SERVING: _ClassVar[HealthResponse.Status]
    STATUS_UNSPECIFIED: HealthResponse.Status
    SERVING: HealthResponse.Status
    NOT_SERVING: HealthResponse.Status
    STATUS_FIELD_NUMBER: _ClassVar[int]
    SERVICE_ID_FIELD_NUMBER: _ClassVar[int]
    DETAIL_FIELD_NUMBER: _ClassVar[int]
    status: HealthResponse.Status
    service_id: str
    detail: str
    def __init__(self, status: _Optional[_Union[HealthResponse.Status, str]] = ..., service_id: _Optional[str] = ..., detail: _Optional[str] = ...) -> None: ...

class LogRecord(_message.Message):
    __slots__ = ("op", "namespace", "id", "values", "produced_unix_us", "partition_hint")
    class Op(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
        __slots__ = ()
        OP_UNSPECIFIED: _ClassVar[LogRecord.Op]
        INSERT: _ClassVar[LogRecord.Op]
        DELETE: _ClassVar[LogRecord.Op]
    OP_UNSPECIFIED: LogRecord.Op
    INSERT: LogRecord.Op
    DELETE: LogRecord.Op
    OP_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    ID_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    PRODUCED_UNIX_US_FIELD_NUMBER: _ClassVar[int]
    PARTITION_HINT_FIELD_NUMBER: _ClassVar[int]
    op: LogRecord.Op
    namespace: str
    id: int
    values: _containers.RepeatedScalarFieldContainer[float]
    produced_unix_us: int
    partition_hint: int
    def __init__(self, op: _Optional[_Union[LogRecord.Op, str]] = ..., namespace: _Optional[str] = ..., id: _Optional[int] = ..., values: _Optional[_Iterable[float]] = ..., produced_unix_us: _Optional[int] = ..., partition_hint: _Optional[int] = ...) -> None: ...
