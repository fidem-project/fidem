"""The agent connects a running `Fidem` to the server of the dashboard, gives the server the manifest of its code,
sends it the load of the process every second and the feed of operations the server subscribes to. When allowed,
it runs the commands and the queries the server asks for.

fidem = Fidem(
    name="wallets",
    version="1.0.0",
    role="web",
    definitions=[instance(PydanticSerializer()), DashboardAgent(url="wss://dashboard/agent", token=token)],
)
"""

from asyncio import CancelledError, Task, create_task, gather, get_running_loop, sleep, timeout_at
from collections.abc import AsyncIterator, Iterable, Iterator, Mapping, MutableSet, Sequence
from enum import Enum, auto
from http import HTTPStatus
from json import dumps, loads
from logging import DEBUG, WARNING, getLogger
from os import getpid
from random import uniform
from socket import gethostname
from typing import Any, Final, Literal

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, ConnectionClosedOK, InvalidStatus, WebSocketException
from websockets.frames import CloseCode
from websockets.typing import Subprotocol

from fidem import ApplicationInfo, Bundle
from fidem.core import (
    DependencyName,
    EffectDependencyDef,
    EffectDependencyLifetime,
    Environment,
    JsonValue,
    Serializer,
)
from fidem.ext.dashboard.execution import ExecutionError, Executor
from fidem.ext.dashboard.manifest import build_manifest, manifest_hash
from fidem.ext.dashboard.metrics import MetricsCollector
from fidem.ext.dashboard.operations import OperationFeed
from fidem.ext.dashboard.protocol import (
    EXECUTE,
    GET_MANIFEST,
    HELLO,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    METRICS,
    OPERATION,
    OPERATION_NOT_FOUND,
    OPERATIONS,
    PARSE_ERROR,
    SUBPROTOCOL,
    SUBSCRIBE,
    UNSUBSCRIBE,
    ErrorObject,
    ErrorResponse,
    HelloParams,
    Manifest,
    Metrics,
    Notification,
    Request,
    RequestId,
    Response,
)

__all__ = [
    "AGENT_NAME",
    "DashboardAgent",
]

_logger = getLogger(__name__)

AGENT_NAME: Final[DependencyName] = "fidem.dashboard_agent"
"""The name of the service of the agent."""

_HELLO_ID: Final = 1
_CLOSE_TIMEOUT: Final = 2.0
"""How long the stop of `Fidem` waits for the server to confirm the close, in seconds."""
_MIN_DELAY: Final = 1.0
_MAX_DELAY: Final = 60.0
_METRICS_PERIOD: Final = 1.0
"""How often the agent sends the load of the process, in seconds."""
_REJECTED_TOKEN_STATUSES: Final = frozenset({HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN})


class _IncompatibleProtocolError(Exception):
    """The server completed the handshake without the subprotocol of the agent."""


class _HelloRejectedError(Exception):
    pass


class _HelloAccepted(Enum):
    """The server answered hello with a result, and the agent starts to send the streams."""

    SIGNAL = auto()


type _Topic = tuple[Literal["metrics", "operations"], None] | tuple[Literal["operation"], int]
"""The method of the notifications of a stream and the id of its operation."""


class _Streams:
    """The notifications of one connection: the metrics and the subscriptions of the server.

    Each stream sends its full state first, then its changes or nothing, and no stream sends before the answer to
    hello. A stream ends when its iterator does.
    """

    def __init__(self, metrics: Iterator[Metrics]) -> None:
        self._streams: Final[dict[_Topic, Iterator[Notification[Any] | None]]] = {
            (METRICS, None): _notifications(METRICS, metrics),
        }
        self._accepted: bool = False

    def accept(self) -> list[Notification[Any]]:
        """The server answered hello: the full states of the streams, from now on the streams send."""
        self._accepted = True
        return self.changes()

    def subscribe(self, topic: _Topic, states: Iterator[Any]) -> list[Notification[Any]]:
        """Starts or restarts the stream, its full state goes at once after hello, otherwise with the acceptance."""
        self._streams[topic] = _notifications(topic[0], states)
        return self._advance([topic]) if self._accepted else []

    def unsubscribe(self, topic: _Topic) -> None:
        self._streams.pop(topic, None)

    def changes(self) -> list[Notification[Any]]:
        return self._advance(tuple(self._streams))

    def _advance(self, topics: Iterable[_Topic]) -> list[Notification[Any]]:
        notifications: list[Notification[Any]] = []
        for topic in topics:
            try:
                notification = next(self._streams[topic])
            except StopIteration:
                del self._streams[topic]
                continue
            if notification is not None:
                notifications.append(notification)
        return notifications


class _Agent:
    """Keeps the connection to the server, the service runs it in a background task."""

    def __init__(
        self,
        *,
        url: str,
        token: str,
        hello: HelloParams,
        manifest: Manifest,
        metrics: MetricsCollector,
        feed: OperationFeed,
        executor: Executor,
    ) -> None:
        self._url: str = url
        self._token: str = token
        self._hello: HelloParams = hello
        self._manifest: Manifest = manifest
        self._metrics: MetricsCollector = metrics
        self._feed: OperationFeed = feed
        self._executor: Executor = executor
        self._executions: Final[MutableSet[Task[None]]] = set()
        """The executions outlive the connection of their request, the cancellation of the agent cancels them."""
        self._failures: int = 0
        """Failed connections in a row: only the first of them is a warning, and the delay doubles with each."""

    async def run(self) -> None:
        try:
            await self._keep_connected()
        finally:
            await _stop(*self._executions)

    async def _keep_connected(self) -> None:
        while True:
            try:
                async with connect(
                    self._url,
                    subprotocols=[Subprotocol(SUBPROTOCOL)],
                    additional_headers={"Authorization": f"Bearer {self._token}"},
                    close_timeout=_CLOSE_TIMEOUT,
                ) as websocket:
                    await self._serve(websocket)
                self._fail("the server closed the connection")
            except _IncompatibleProtocolError:
                _logger.warning(
                    "The dashboard %s does not speak %s, the agent does not connect again until restart",
                    self._url,
                    SUBPROTOCOL,
                )
                return
            except InvalidStatus as error:
                status = error.response.status_code
                self._fail("the server rejected the token" if status in _REJECTED_TOKEN_STATUSES else str(error))
            except (OSError, TimeoutError, WebSocketException, _HelloRejectedError) as error:
                self._fail(str(error) or type(error).__name__)
            except Exception:
                # The boundary of the agent: an error in it must not stop the application.
                _logger.exception("The dashboard agent failed, it connects again")
                self._failures += 1
            await sleep(_delay(self._failures))

    def _fail(self, reason: str) -> None:
        _logger.log(
            WARNING if self._failures == 0 else DEBUG,
            "No connection to the dashboard %s: %s, the agent connects again",
            self._url,
            reason,
        )
        self._failures += 1

    async def _serve(self, websocket: ClientConnection) -> None:
        """Says hello and answers the requests of the server until the connection closes."""
        if websocket.subprotocol != SUBPROTOCOL:
            await websocket.close(CloseCode.PROTOCOL_ERROR, f"{SUBPROTOCOL} is required")
            raise _IncompatibleProtocolError
        try:
            await websocket.send(_encode(Request(jsonrpc="2.0", id=_HELLO_ID, method=HELLO, params=self._hello)))
            await self._exchange(websocket)
        except CancelledError:
            # The stop of `Fidem` cancels the agent, and a normal close tells the server that this is no failure.
            await websocket.close()
            raise
        except ConnectionClosedOK:
            # `run` tells that the server closed the connection.
            return

    async def _exchange(self, websocket: ClientConnection) -> None:
        """Answers the server and, after the answer to hello, sends a snapshot of the metrics and the changes of the
        subscriptions every period.

        A slow send delays the next snapshot, and the changes meanwhile go with it. Waiting for a message is cut
        at the time of the next snapshot, which websockets allows without losing data.
        """
        loop = get_running_loop()
        streams = _Streams(self._metrics.snapshots())
        snapshot_at: float | None = None
        while True:
            try:
                async with timeout_at(snapshot_at):
                    data = await websocket.recv()
            except TimeoutError:
                await _send_all(websocket, streams.changes())
                snapshot_at = loop.time() + _METRICS_PERIOD
                continue
            match self._reply(data, streams, websocket):
                case _HelloAccepted.SIGNAL:
                    await _send_all(websocket, streams.accept())
                    snapshot_at = loop.time() + _METRICS_PERIOD
                case messages:
                    await _send_all(websocket, messages)

    def _reply(
        self,
        data: str | bytes,
        streams: _Streams,
        websocket: ClientConnection,
    ) -> Sequence[Mapping[str, object]] | _HelloAccepted:
        """The messages to send in reply, a new subscription sends its full state right after the answer.

        An execution answers on its own when its operation finishes."""
        try:
            message = loads(data)
        except ValueError:
            return [_error(None, PARSE_ERROR, "Parse error")]
        match message:
            case {"jsonrpc": "2.0", "id": int() | str() as request_id, "method": str(method)}:
                return self._call(request_id, method, message.get("params"), streams, websocket)
            case {"jsonrpc": "2.0", "method": str()}:
                # The agent knows no notifications yet.
                return []
            case {"jsonrpc": "2.0", "id": request_id, "result": _} if request_id == _HELLO_ID:
                self._connected()
                return _HelloAccepted.SIGNAL
            case {"jsonrpc": "2.0", "id": request_id, "error": error} if request_id == _HELLO_ID:
                raise _HelloRejectedError(f"the server rejected hello: {error}")
            case _:
                return [_error(None, INVALID_REQUEST, "Invalid Request")]

    def _call(
        self,
        request_id: RequestId,
        method: str,
        params: JsonValue,
        streams: _Streams,
        websocket: ClientConnection,
    ) -> Sequence[Mapping[str, object]]:
        if method == GET_MANIFEST:
            if params:
                return [_error(request_id, INVALID_PARAMS, "Invalid params: get_manifest takes none")]
            return [Response(jsonrpc="2.0", id=request_id, result=self._manifest)]
        if method in {SUBSCRIBE, UNSUBSCRIBE}:
            return self._subscription(request_id, method, params, streams)
        if method == EXECUTE:
            task = create_task(self._execute(websocket, request_id, params), name=f"{AGENT_NAME}.execute")
            self._executions.add(task)
            task.add_done_callback(self._executions.discard)
            return []
        return [_error(request_id, METHOD_NOT_FOUND, "Method not found")]

    async def _execute(self, websocket: ClientConnection, request_id: RequestId, params: JsonValue) -> None:
        """Runs in a task of its own, so a long operation keeps neither the metrics nor the other requests waiting."""
        reply: Response[object] | ErrorResponse
        try:
            reply = Response(jsonrpc="2.0", id=request_id, result=await self._executor.execute(params))
        except ExecutionError as error:
            reply = _error(request_id, error.code, str(error), error.data)
        except Exception:
            # The boundary of an execution, such as a bug of the serializer: it must not stop the agent.
            _logger.exception("The dashboard agent failed to execute a request")
            reply = _error(request_id, INTERNAL_ERROR, "Internal error")
        try:
            await websocket.send(_encode(reply))
        except ConnectionClosed:
            _logger.debug("The connection to the dashboard %s closed, the answer to execute is lost", self._url)

    def _subscription(
        self,
        request_id: RequestId,
        method: str,
        params: JsonValue,
        streams: _Streams,
    ) -> Sequence[Mapping[str, object]]:
        topic = _topic(params)
        if topic is None:
            return [_error(request_id, INVALID_PARAMS, f"Invalid params: {method} takes a topic of operations")]
        reply = Response(jsonrpc="2.0", id=request_id, result=None)
        if method == UNSUBSCRIBE:
            streams.unsubscribe(topic)
            return [reply]
        _, operation_id = topic
        states = self._feed.operations() if operation_id is None else self._feed.operation(operation_id)
        if states is None:
            return [_error(request_id, OPERATION_NOT_FOUND, "Operation not found")]
        return [reply, *streams.subscribe(topic, states)]

    def _connected(self) -> None:
        _logger.info("Connected to the dashboard %s", self._url)
        self._failures = 0


class DashboardAgent(Bundle):
    """Connects the process to the server of the dashboard while `Fidem` runs, the application does not wait for it.

    The agent needs a `Serializer` in the dependencies for the JSON Schema of the messages. It builds the manifest
    on start, so an error in it fails the start, except a type without a schema, which gets the text of the error.

    An unavailable server does not stop the start, and a lost connection is restored with a delay from 1 to 60 s.
    A server that does not speak the protocol of the agent is not connected again until the process restarts.

    With `allow_execute` the dashboard runs commands and queries as a client of the application: the guards check
    them, and the user of the dashboard gives the inputs, such as a token of a user of the application.
    """

    def __init__(self, *, url: str, token: str, allow_execute: bool = False) -> None:
        """`url` is the WebSocket endpoint of the server for agents, `token` is the token the server checks."""
        self._url: str = url
        self._token: str = token
        self._allow_execute: bool = allow_execute
        super().__init__(EffectDependencyDef(AGENT_NAME, self._agent, lifetime=EffectDependencyLifetime.SERVICE))

    async def _agent(
        self,
        environment: Environment,
        serializer: Serializer,
        application: ApplicationInfo,
    ) -> AsyncIterator[_Agent]:
        manifest = build_manifest(environment.model, serializer)
        hello = HelloParams(
            application=application.name,
            version=application.version,
            role=application.role,
            instance=f"{gethostname()}:{getpid()}",
            manifest_hash=manifest_hash(manifest),
            allow_execute=self._allow_execute,
        )
        metrics = MetricsCollector()
        feed = OperationFeed()
        agent = _Agent(
            url=self._url,
            token=self._token,
            hello=hello,
            manifest=manifest,
            metrics=metrics,
            feed=feed,
            executor=Executor(environment=environment, serializer=serializer, feed=feed, allowed=self._allow_execute),
        )
        with environment.observe(metrics), environment.observe(feed):
            loop_lag = create_task(metrics.watch_loop_lag(), name=f"{AGENT_NAME}.loop_lag")
            task = create_task(agent.run(), name=AGENT_NAME)
            try:
                yield agent
            finally:
                # The agent closes the connection on the cancellation, the server confirms the close within the close timeout.
                await _stop(task)
                await _stop(loop_lag)


async def _stop(*tasks: Task[None]) -> None:
    """Cancels the tasks and waits for their ends."""
    for task in tasks:
        task.cancel()
    await gather(*tasks, return_exceptions=True)


def _delay(failures: int) -> float:
    """From 1 to 60 s, doubling, cut by up to a half so that the agents of a restarted server spread."""
    # Ten doublings pass the maximum, and a bounded power does not overflow a float after a day without the server.
    delay = min(_MIN_DELAY * 2 ** min(failures - 1, 10), _MAX_DELAY)
    return delay * uniform(0.5, 1)  # noqa: S311 - jitter needs no cryptographic strength


def _topic(params: JsonValue) -> _Topic | None:
    """The topic of `SubscriptionParams`, `None` for invalid params."""
    match params:
        case {"topic": {"kind": "operations"}}:
            return (OPERATIONS, None)
        case {"topic": {"kind": "operation", "id": int(operation_id)}} if not isinstance(operation_id, bool):
            return (OPERATION, operation_id)
        case _:
            return None


def _notifications[ParamsT](method: str, states: Iterator[ParamsT | None]) -> Iterator[Notification[ParamsT] | None]:
    for params in states:
        yield None if params is None else Notification(jsonrpc="2.0", method=method, params=params)


async def _send_all(websocket: ClientConnection, messages: Iterable[Mapping[str, object]]) -> None:
    for message in messages:
        await websocket.send(_encode(message))


def _error(request_id: RequestId | None, code: int, message: str, data: object = None) -> ErrorResponse:
    error = ErrorObject(code=code, message=message)
    if data is not None:
        error["data"] = data
    return ErrorResponse(jsonrpc="2.0", id=request_id, error=error)


def _encode(message: Mapping[str, object]) -> str:
    return dumps(message, ensure_ascii=False)
