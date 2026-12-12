from asyncio import Queue, timeout
from collections.abc import Callable, MutableSet, Sequence
from http import HTTPStatus
from json import dumps, loads
from types import TracebackType
from typing import Any, Literal, Self

from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.http11 import Request as HttpRequest, Response as HttpResponse
from websockets.typing import Subprotocol

from fidem.ext.dashboard.protocol import (
    GET_MANIFEST,
    INVALID_PARAMS,
    METRICS,
    OPERATION,
    OPERATIONS,
    SUBPROTOCOL,
    HelloParams,
    Manifest,
    Metrics,
    Operation,
    Operations,
)

type HelloAnswer = Literal["result", "error", "none"]

TOKEN = "secret"
WAIT = 5
"""The longest wait for the agent in seconds."""
METRICS_PERIOD = 0.01
"""The period of the metrics and the changes of the subscriptions in the tests, in seconds."""


async def next_item[ItemT](queue: Queue[ItemT]) -> ItemT:
    """The next item the agent caused, a stuck agent fails the test."""
    async with timeout(WAIT):
        return await queue.get()


async def next_matching[ItemT](queue: Queue[ItemT], matches: Callable[[ItemT], bool]) -> ItemT:
    """The next item that matches, skipping the others: notifications come every period whatever the test does."""
    while not matches(item := await next_item(queue)):
        pass
    return item


def request(method: str, params: object, request_id: int = 30) -> str:
    """A JSON-RPC request of the server to the agent."""
    return dumps({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})


def is_final(operation: Operation) -> bool:
    return operation["operation"]["status"] != "running"


class FakeDashboard:
    """The server of the dashboard for the tests of the agent: it records hellos, metrics and the feed of operations
    and asks for unknown manifests.

    It accepts only `TOKEN` and selects `subprotocol` when the agent offers it, otherwise it completes the handshake
    without a subprotocol, as a server of another version of the protocol. `hello_answer` is the answer to hello: a result, an error
    or none at all.
    """

    def __init__(
        self,
        *,
        subprotocol: str = SUBPROTOCOL,
        hello_answer: HelloAnswer = "result",
    ) -> None:
        self._subprotocol: Subprotocol = Subprotocol(subprotocol)
        self.known_hashes: MutableSet[str] = set()
        self._hello_answer: HelloAnswer = hello_answer
        self.handshakes: Queue[int] = Queue()
        """The statuses of the handshakes."""
        self.hellos: Queue[HelloParams] = Queue()
        self.manifests: Queue[Manifest] = Queue()
        self.metrics: Queue[Metrics] = Queue()
        self.operations: Queue[Operations] = Queue()
        self.operation: Queue[Operation] = Queue()
        self.closes: Queue[int | None] = Queue()
        """The close codes the agents sent."""
        self._replies: Queue[Any] = Queue()
        self._connections: MutableSet[ServerConnection] = set()
        self._server: Server | None = None

    async def __aenter__(self) -> Self:
        self._server = await serve(
            self._handle,
            "127.0.0.1",
            0,
            process_request=self._check_token,
            select_subprotocol=self._select_subprotocol,
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()

    @property
    def url(self) -> str:
        assert self._server is not None
        [socket] = self._server.sockets
        host, port = socket.getsockname()
        return f"ws://{host}:{port}"

    async def drop_connections(self) -> None:
        """Closes the connections of the agents like a restart of the server."""
        for connection in tuple(self._connections):
            await connection.close()

    async def send(self, *messages: str) -> Any:
        """Sends the messages to the only agent and returns its first reply."""
        [connection] = self._connections
        for message in messages:
            await connection.send(message)
        return await self.reply()

    async def reply(self) -> Any:
        """The next reply of the agent, such as the answer to an execution that finished after other requests."""
        return await next_item(self._replies)

    def _check_token(self, connection: ServerConnection, request: HttpRequest) -> HttpResponse | None:
        if request.headers.get("Authorization") != f"Bearer {TOKEN}":
            self.handshakes.put_nowait(HTTPStatus.UNAUTHORIZED)
            return connection.respond(HTTPStatus.UNAUTHORIZED, "Invalid token\n")
        self.handshakes.put_nowait(HTTPStatus.SWITCHING_PROTOCOLS)
        return None

    def _select_subprotocol(self, connection: ServerConnection, offered: Sequence[Subprotocol]) -> Subprotocol | None:
        return self._subprotocol if self._subprotocol in offered else None

    async def _handle(self, connection: ServerConnection) -> None:
        self._connections.add(connection)
        try:
            if connection.subprotocol is not None:
                await self._greet(connection)
            async for data in connection:
                message = loads(data)
                method = message.get("method")
                if method == METRICS:
                    self.metrics.put_nowait(message["params"])
                elif method == OPERATIONS:
                    self.operations.put_nowait(message["params"])
                elif method == OPERATION:
                    self.operation.put_nowait(message["params"])
                else:
                    self._replies.put_nowait(message)
        finally:
            self._connections.discard(connection)
            self.closes.put_nowait(connection.close_code)

    async def _greet(self, connection: ServerConnection) -> None:
        hello = loads(await connection.recv())
        params: HelloParams = hello["params"]
        if self._hello_answer == "error":
            await connection.send(
                dumps({"jsonrpc": "2.0", "id": hello["id"], "error": {"code": INVALID_PARAMS, "message": "No"}})
            )
            return
        if params["manifest_hash"] not in self.known_hashes:
            await connection.send(dumps({"jsonrpc": "2.0", "id": "manifest", "method": GET_MANIFEST}))
            response: dict[str, Any] = loads(await connection.recv())
            self.manifests.put_nowait(response["result"])
            self.known_hashes.add(params["manifest_hash"])
        if self._hello_answer == "result":
            await connection.send(dumps({"jsonrpc": "2.0", "id": hello["id"], "result": None}))
        self.hellos.put_nowait(params)
