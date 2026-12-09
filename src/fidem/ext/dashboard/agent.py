"""The agent connects a running `Fidem` to the server of the dashboard, gives the server the manifest of its code
and sends it the load of the process every second.

fidem = Fidem(
    name="wallets",
    version="1.0.0",
    role="web",
    definitions=[instance(PydanticSerializer()), DashboardAgent(url="wss://dashboard/agent", token=token)],
)
"""

from asyncio import CancelledError, Task, create_task, get_running_loop, sleep, timeout_at, wait
from collections.abc import AsyncIterator, Mapping
from enum import Enum, auto
from http import HTTPStatus
from json import dumps, loads
from logging import DEBUG, WARNING, getLogger
from os import getpid
from random import uniform
from socket import gethostname
from typing import Final

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosedOK, InvalidStatus, WebSocketException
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
from fidem.ext.dashboard.manifest import build_manifest, manifest_hash
from fidem.ext.dashboard.metrics import MetricsCollector
from fidem.ext.dashboard.protocol import (
    GET_MANIFEST,
    HELLO,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    METRICS,
    PARSE_ERROR,
    SUBPROTOCOL,
    ErrorResponse,
    HelloParams,
    Manifest,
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
    """The server answered hello with a result, and the agent starts to send the metrics."""

    SIGNAL = auto()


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
    ) -> None:
        self._url: str = url
        self._token: str = token
        self._hello: HelloParams = hello
        self._manifest: Manifest = manifest
        self._metrics: MetricsCollector = metrics
        self._failures: int = 0
        """Failed connections in a row: only the first of them is a warning, and the delay doubles with each."""

    async def run(self) -> None:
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
        """Answers the server and, after the answer to hello, sends a snapshot of the metrics every period.

        A slow send delays the next snapshot, and the changes meanwhile go with it. Waiting for a message is cut
        at the time of the next snapshot, which websockets allows without losing data.
        """
        loop = get_running_loop()
        snapshots = self._metrics.snapshots()
        snapshot_at: float | None = None
        while True:
            try:
                async with timeout_at(snapshot_at):
                    data = await websocket.recv()
            except TimeoutError:
                await websocket.send(_encode(Notification(jsonrpc="2.0", method=METRICS, params=next(snapshots))))
                snapshot_at = loop.time() + _METRICS_PERIOD
                continue
            match self._reply(data):
                case None:
                    pass
                case _HelloAccepted.SIGNAL:
                    snapshot_at = loop.time()
                case reply:
                    await websocket.send(_encode(reply))

    def _reply(self, data: str | bytes) -> Response[Manifest] | ErrorResponse | _HelloAccepted | None:
        try:
            message = loads(data)
        except ValueError:
            return _error(None, PARSE_ERROR, "Parse error")
        match message:
            case {"jsonrpc": "2.0", "id": int() | str() as request_id, "method": str(method)}:
                return self._call(request_id, method, message.get("params"))
            case {"jsonrpc": "2.0", "method": str()}:
                # The agent knows no notifications yet.
                return None
            case {"jsonrpc": "2.0", "id": request_id, "result": _} if request_id == _HELLO_ID:
                self._connected()
                return _HelloAccepted.SIGNAL
            case {"jsonrpc": "2.0", "id": request_id, "error": error} if request_id == _HELLO_ID:
                raise _HelloRejectedError(f"the server rejected hello: {error}")
            case _:
                return _error(None, INVALID_REQUEST, "Invalid Request")

    def _call(self, request_id: RequestId, method: str, params: JsonValue) -> Response[Manifest] | ErrorResponse:
        if method != GET_MANIFEST:
            return _error(request_id, METHOD_NOT_FOUND, "Method not found")
        if params:
            return _error(request_id, INVALID_PARAMS, "Invalid params: get_manifest takes none")
        return Response(jsonrpc="2.0", id=request_id, result=self._manifest)

    def _connected(self) -> None:
        _logger.info("Connected to the dashboard %s", self._url)
        self._failures = 0


class DashboardAgent(Bundle):
    """Connects the process to the server of the dashboard while `Fidem` runs, the application does not wait for it.

    The agent needs a `Serializer` in the dependencies for the JSON Schema of the messages. It builds the manifest
    on start, so an error in it fails the start, except a type without a schema, which gets the text of the error.

    An unavailable server does not stop the start, and a lost connection is restored with a delay from 1 to 60 s.
    A server that does not speak the protocol of the agent is not connected again until the process restarts.
    """

    def __init__(self, *, url: str, token: str) -> None:
        """`url` is the WebSocket endpoint of the server for agents, `token` is the token the server checks."""
        self._url: str = url
        self._token: str = token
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
        )
        metrics = MetricsCollector()
        agent = _Agent(url=self._url, token=self._token, hello=hello, manifest=manifest, metrics=metrics)
        with environment.observe(metrics):
            loop_lag = create_task(metrics.watch_loop_lag(), name=f"{AGENT_NAME}.loop_lag")
            task = create_task(agent.run(), name=AGENT_NAME)
            try:
                yield agent
            finally:
                # The agent closes the connection on the cancellation, the server confirms the close within the close timeout.
                await _stop(task)
                await _stop(loop_lag)


async def _stop(task: Task[None]) -> None:
    """Cancels the task and waits for its end."""
    task.cancel()
    await wait([task])


def _delay(failures: int) -> float:
    """From 1 to 60 s, doubling, cut by up to a half so that the agents of a restarted server spread."""
    # Ten doublings pass the maximum, and a bounded power does not overflow a float after a day without the server.
    delay = min(_MIN_DELAY * 2 ** min(failures - 1, 10), _MAX_DELAY)
    return delay * uniform(0.5, 1)  # noqa: S311 - jitter needs no cryptographic strength


def _error(request_id: RequestId | None, code: int, message: str) -> ErrorResponse:
    return ErrorResponse(jsonrpc="2.0", id=request_id, error={"code": code, "message": message})


def _encode(message: Mapping[str, object]) -> str:
    return dumps(message, ensure_ascii=False)
