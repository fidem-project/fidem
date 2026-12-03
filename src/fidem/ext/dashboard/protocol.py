"""The protocol between the agent and the server of the dashboard: JSON-RPC 2.0 over WebSocket.

The agent connects with the token in `Authorization: Bearer` and offers the subprotocol `SUBPROTOCOL`. A server that
does not speak this major version completes the handshake without a subprotocol, and the agent does not connect
again until the process restarts.

Right after the connection the agent sends `hello`. When the server has no manifest with the hash from `hello`,
it calls `get_manifest` before it answers `hello`.

The module needs only the standard library, so the server imports it without `websockets`.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Final, Literal, NotRequired, TypedDict

__all__ = [
    "GET_MANIFEST",
    "HELLO",
    "INVALID_PARAMS",
    "INVALID_REQUEST",
    "METHOD_NOT_FOUND",
    "PARSE_ERROR",
    "PROTOCOL_VERSION",
    "SUBPROTOCOL",
    "Argument",
    "Command",
    "Dependency",
    "Effect",
    "ErrorObject",
    "ErrorResponse",
    "Event",
    "EventHandler",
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
    "Middleware",
    "Query",
    "Request",
    "RequestId",
    "Response",
    "ResultFields",
]

PROTOCOL_VERSION: Final = 1
"""The major version, the server and the agent speak only the same one."""
SUBPROTOCOL: Final = f"fidem-dashboard.{PROTOCOL_VERSION}"

HELLO: Final = "hello"
"""The agent introduces the process: `HelloParams`, the result is `None`."""
GET_MANIFEST: Final = "get_manifest"
"""The server asks the agent for its manifest: no params, the result is `Manifest`."""

PARSE_ERROR: Final = -32700
INVALID_REQUEST: Final = -32600
METHOD_NOT_FOUND: Final = -32601
INVALID_PARAMS: Final = -32602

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
