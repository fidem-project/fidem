"""The protocol between the agent and the server of the dashboard: JSON-RPC 2.0 over WebSocket.

The agent connects with the token in `Authorization: Bearer` and offers the subprotocol `SUBPROTOCOL`. A server that
does not speak this major version completes the handshake without a subprotocol, and the agent does not connect
again until the process restarts.

Right after the connection the agent sends `hello`. When the server has no manifest with the hash from `hello`,
it calls `get_manifest` before it answers `hello`. After the answer to `hello` the agent sends the notification
`metrics` every second while the connection lives.

The server subscribes to the feed of operations with `subscribe` and stops with `unsubscribe`, both answer `None`.
Right after the answer to `subscribe` the agent sends the full state of the topic, then the changes since its
previous notification every second with the metrics, only when there are any. The method of a notification is the
kind of its topic. The subscriptions live with the connection, and nothing is sent before the answer to `hello`.

When `hello` allows the execution, the server runs commands and queries with `execute`. The agent answers when
the operation finishes and goes on with the other requests meanwhile. A lost connection loses the answer but does
not stop the operation.

The module needs only the standard library, so the server imports it without `websockets`.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal, NotRequired, TypedDict

__all__ = [
    "EXECUTE",
    "EXECUTION_NOT_ALLOWED",
    "GET_MANIFEST",
    "HELLO",
    "INTERNAL_ERROR",
    "INVALID_PARAMS",
    "INVALID_REQUEST",
    "MESSAGE_NOT_FOUND",
    "METHOD_NOT_FOUND",
    "METRICS",
    "OPERATION",
    "OPERATIONS",
    "OPERATION_FAILED",
    "OPERATION_NOT_FOUND",
    "PARSE_ERROR",
    "PROTOCOL_VERSION",
    "SUBPROTOCOL",
    "SUBSCRIBE",
    "UNSUBSCRIBE",
    "Argument",
    "Command",
    "Dependency",
    "Effect",
    "ErrorObject",
    "ErrorResponse",
    "Event",
    "EventHandler",
    "ExecuteParams",
    "ExecuteResult",
    "ExecutionKind",
    "Function",
    "Guard",
    "HandlerFields",
    "HelloParams",
    "Input",
    "JsonObject",
    "Lifetime",
    "Manifest",
    "MessageFields",
    "Metrics",
    "Middleware",
    "Notification",
    "Operation",
    "OperationFailure",
    "OperationKind",
    "OperationMetrics",
    "OperationStatus",
    "OperationStep",
    "OperationSummary",
    "OperationTopic",
    "Operations",
    "OperationsTopic",
    "Query",
    "Request",
    "RequestId",
    "Response",
    "ResultFields",
    "StepError",
    "StepKind",
    "SubscriptionParams",
]

PROTOCOL_VERSION: Final = 1
"""The major version, the server and the agent speak only the same one."""
SUBPROTOCOL: Final = f"fidem-dashboard.{PROTOCOL_VERSION}"

HELLO: Final = "hello"
"""The agent introduces the process: `HelloParams`, the result is `None`."""
GET_MANIFEST: Final = "get_manifest"
"""The server asks the agent for its manifest: no params, the result is `Manifest`."""
METRICS: Final = "metrics"
"""The agent sends the load of the process: a notification, the params are `Metrics`."""
SUBSCRIBE: Final = "subscribe"
"""The server subscribes to a topic of the feed of operations: `SubscriptionParams`, the result is `None`.

Subscribing again sends the full state again. An unknown operation is the error `OPERATION_NOT_FOUND`."""
UNSUBSCRIBE: Final = "unsubscribe"
"""The server stops a subscription: `SubscriptionParams`, the result is `None` even without the subscription."""
OPERATIONS: Final = "operations"
"""The agent sends the list of operations to its subscription: a notification, the params are `Operations`."""
OPERATION: Final = "operation"
"""The agent sends the steps of one operation to its subscription: a notification, the params are `Operation`."""
EXECUTE: Final = "execute"
"""The server runs a command or a query: `ExecuteParams`, the result is `ExecuteResult`.

The guards check the message as for any client. A request the agent cannot run is the error `INVALID_PARAMS` with
the reason, before the operation starts. An exception of the operation is the error `OPERATION_FAILED`."""

PARSE_ERROR: Final = -32700
INVALID_REQUEST: Final = -32600
METHOD_NOT_FOUND: Final = -32601
INVALID_PARAMS: Final = -32602
INTERNAL_ERROR: Final = -32603
OPERATION_NOT_FOUND: Final = -32001
"""The operation of the topic is neither running nor among the last finished ones."""
MESSAGE_NOT_FOUND: Final = -32002
"""The role has no command or query with the name and the version, for example after a deploy."""
OPERATION_FAILED: Final = -32003
"""The operation raised an exception, the data is `OperationFailure`."""
EXECUTION_NOT_ALLOWED: Final = -32004
"""The agent does not allow the execution."""

type RequestId = int | str
type JsonObject = Mapping[str, Any]
"""A JSON object of the user data, such as a JSON Schema: msgspec on the server does not check recursive aliases."""


# ── JSON-RPC ──────────────────────────────────────────────
class Request[ParamsT](TypedDict):
    jsonrpc: Literal["2.0"]
    id: RequestId
    method: str
    params: NotRequired[ParamsT]


class Response[ResultT](TypedDict):
    jsonrpc: Literal["2.0"]
    id: RequestId
    result: ResultT


class Notification[ParamsT](TypedDict):
    jsonrpc: Literal["2.0"]
    method: str
    params: ParamsT


class ErrorObject(TypedDict):
    code: int
    message: str
    data: NotRequired[Any]


class ErrorResponse(TypedDict):
    jsonrpc: Literal["2.0"]
    id: RequestId | None
    """`None` when the id of the request is unknown, for example when the request is not JSON."""
    error: ErrorObject


class HelloParams(TypedDict):
    application: str
    version: str
    role: str
    instance: str
    """`hostname:pid`."""
    manifest_hash: str
    """SHA-256 of the canonical JSON of the manifest: sorted keys, no spaces."""
    allow_execute: NotRequired[bool]
    """Whether the agent runs `execute`, an agent before fidem 0.5 does not send it and does not run it."""


# ── Manifest ──────────────────────────────────────────────
# Entries refer to each other by name, the type is written only in the entry itself. Types are written by their
# paths `module.qualname`, generic ones like in `typing`: `list[app.Activity]`, builtins without a module.


class Argument(TypedDict):
    parameter: str
    dependency: str
    """A dependency of the application for an effect handler or a factory. A guard, an input or a builtin
    `message` or `message_id` for a guard, a message middleware or a message handler."""


class Function(TypedDict):
    path: str
    doc: str | None
    arguments: Sequence[Argument]


class Middleware(TypedDict):
    name: str
    """The name of the declaration for a middleware of `Fidem`. Another middleware of the own list of an operation
    is `operation.middleware`, the operation of an event handler is `event.handler`: the own list may give the name
    of a middleware of `Fidem` to another one."""
    function: Function


type ExecutionKind = Literal["staged", "atomic"]


class HandlerFields(TypedDict):
    """The fields of a command, a query or an event handler as the engine runs it."""

    handler: Function
    middlewares: Sequence[str]
    """The message middlewares that run, from the outer one."""
    guards: Sequence[str]
    """The guards that run, in their order, the guards of the middlewares included."""
    inputs: Sequence[str]
    """The inputs the guards need."""


class MessageFields(TypedDict):
    """The fields of a command, a query or an event."""

    name: str
    version: int
    type: str
    doc: str | None
    schema: JsonObject | None
    schema_error: str | None
    """Why the serializer has no schema of the type, when it has none."""


class ResultFields(TypedDict):
    """The fields of a command or a query."""

    result: str
    result_schema: JsonObject | None
    result_schema_error: str | None


class Command(MessageFields, ResultFields, HandlerFields):
    kind: ExecutionKind
    events: Sequence[str]
    """The events the handler may publish, a declared base stands for its declared subclasses."""


class Query(MessageFields, ResultFields, HandlerFields):
    pass


class EventHandler(HandlerFields):
    name: str
    kind: ExecutionKind
    events: Sequence[str]


class Event(MessageFields):
    handlers: Sequence[EventHandler]


class Guard(TypedDict):
    name: str
    type: str
    """The type of the value of the guard."""
    function: Function


class Input(TypedDict):
    name: str
    type: str
    doc: str | None
    schema: JsonObject | None
    """The form of the input in the dashboard, an operation that needs an input without a schema cannot run there."""
    schema_error: str | None


class Effect(TypedDict):
    name: str
    version: int
    type: str
    category: str
    """The nearest base class of the effect in the core, such as `ExternalWriteEffect`."""
    doc: str | None
    handler: Function
    middlewares: Sequence[str]
    """The effect middlewares that run, from the outer one."""


type Lifetime = Literal["application", "service", "message", "transaction", "effect"]


class Dependency(TypedDict):
    name: str
    type: str
    lifetime: Lifetime
    factory: Function | None
    """`None` for a builtin dependency."""


class Manifest(TypedDict):
    """The code of a role: the declarations and their resolved links, without the application and the process.

    Lists whose order means nothing are sorted by name, so the order of the declarations does not change the hash.
    """

    commands: Sequence[Command]
    queries: Sequence[Query]
    events: Sequence[Event]
    message_middlewares: Sequence[Middleware]
    """The middlewares the handlers run, each once."""
    guards: Sequence[Guard]
    inputs: Sequence[Input]
    effects: Sequence[Effect]
    effect_middlewares: Sequence[Middleware]
    """The middlewares the effects run, each once, they bind nothing."""
    dependencies: Sequence[Dependency]


# ── Metrics ───────────────────────────────────────────────
# The counters accumulate from the start of the agent, a reconnection does not reset them. Rates and percentiles
# come from the difference of two snapshots.

type OperationKind = Literal["command_handler", "query_handler", "event_handler"]


class OperationMetrics(TypedDict):
    name: str
    """The name of the command or the query, of a handler of an event — `event.handler`."""
    kind: OperationKind
    started: int
    succeeded: int
    failed: int
    """Finished with any exception but a cancellation, a domain error too."""
    cancelled: int
    durations: Sequence[int]
    """The finished operations by the buckets of `Metrics.duration_buckets`, the last one is longer than its last
    bound. A bucket counts only the durations of its own range, so the sum is the number of finished operations."""


class Metrics(TypedDict):
    uptime: float
    """Monotonic seconds from the start of the agent."""
    full: bool
    """The first snapshot of a connection is full, the next ones carry only the operations that changed since the
    previous snapshot. An operation absent from a full snapshot never started."""
    duration_buckets: NotRequired[Sequence[float]]
    """The upper bounds of the buckets in seconds, each including its bound, only in a full snapshot."""
    operations: Sequence[OperationMetrics]
    loop_lag_max: float
    """The longest delay of the event loop since the previous snapshot in seconds."""
    cpu_seconds: float
    """CPU time of the process: user and system time of all its threads."""
    memory_bytes: int | None
    """The resident set size of the process, `None` where `/proc` is unavailable."""


# ── Operations ────────────────────────────────────────────
# The agent keeps the running operations and the last 200 finished ones with their steps. An operation is the root
# step of its tree. Times of the steps are seconds from the start of the operation by a monotonic clock.

type StepKind = Literal[
    "command_handler",
    "query_handler",
    "event_handler",
    "guard",
    "message_middleware",
    "message_handler",
    "transaction",
    "effect",
    "effect_middleware",
    "effect_handler",
    "dependency_open",
    "dependency_close",
    "event",
]
"""The values of `fidem.core.StepKind`, the first three are the kinds of the operations."""
type OperationStatus = Literal["running", "succeeded", "failed", "cancelled"]


class OperationsTopic(TypedDict):
    """The running operations and the last finished ones, without their steps."""

    kind: Literal["operations"]


class OperationTopic(TypedDict):
    """The steps of one operation until it finishes."""

    kind: Literal["operation"]
    id: int


class SubscriptionParams(TypedDict):
    """msgspec encodes the params but does not decode the union of the topics, only the agent reads them."""

    topic: OperationsTopic | OperationTopic


class StepError(TypedDict):
    type: str
    """`module.qualname` of the exception, builtins without the module."""
    message: str
    """The text of the exception, a longer one is cut at 1000 characters and ends with `…`."""


class OperationSummary(TypedDict):
    id: int
    """The number of the operation in the agent, from 1 by the order of the starts."""
    kind: OperationKind
    name: str
    """The name of the command or the query, of a handler of an event — `event.handler`."""
    message_id: str
    started_at: float
    """Unix seconds by the clock of the agent."""
    duration: float | None
    """Seconds, `None` while the operation runs."""
    status: OperationStatus
    error_type: str | None
    """`module.qualname` of the exception of the operation, a cancellation too."""
    steps: int
    """The recorded steps, the operation itself is one of them."""
    dropped_steps: int
    """The steps past the limit of 1000, they are not recorded."""


class OperationStep(TypedDict):
    index: int
    """The number of the step in the operation by the order of the starts, the operation itself is 0."""
    parent: int | None
    """`None` for the operation."""
    kind: StepKind
    name: str
    offset: float
    """Seconds from the start of the operation to the start of the step."""
    duration: float | None
    """Seconds, `None` while the step runs."""
    error: StepError | None


class Operations(TypedDict):
    """The full state of the list or its changes since the previous notification.

    The changes carry the operations that started and still run and the operations that finished. A running
    operation comes when it starts and again when it finishes, so its counters of steps lag until then.
    """

    full: bool
    operations: Sequence[OperationSummary]
    """By the order of the starts."""
    dropped: int
    """The finished operations past the last 200 that did not make it into the changes."""


class Operation(TypedDict):
    """The full state of an operation or its changes since the previous notification.

    A changed step replaces the step with the same index. The notification with a final status is the last one.
    """

    full: bool
    operation: OperationSummary
    steps: Sequence[OperationStep]
    """The changed steps, all of them in the full state, by index."""


class ExecuteParams(TypedDict):
    name: str
    version: int
    message: JsonObject
    """The message in the JSON of the serializer of the application."""
    inputs: JsonObject
    """The name of each input the operation needs, and its value in the JSON of the serializer."""
    idempotency_key: NotRequired[str]
    """The key of the client, the seed of the message id; without it the message id is random."""


class ExecuteResult(TypedDict):
    result: Any
    """The result in the JSON of the serializer, `None` when the agent cannot send it."""
    result_error: str | None
    """Why the agent cannot send the result: the serializer does not encode it, or its JSON is longer than 1 MiB."""
    message_id: str
    operation: int
    """The number of the operation in the feed of operations."""


class OperationFailure(TypedDict):
    type: str
    """`module.qualname` of the exception of the operation, builtins without the module."""
    message: str
    """The text of the exception, a longer one is cut at 1000 characters and ends with `…`."""
    message_id: str | None
    """`None` when the operation did not start."""
    operation: int | None
    """The number of the operation in the feed of operations, `None` when the operation did not start."""
