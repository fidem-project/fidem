from asyncio import Event, all_tasks
from collections.abc import Mapping
from dataclasses import dataclass
from logging import INFO
from typing import Any, override

import pytest

from fidem import (
    Command,
    Definition,
    Fidem,
    Query,
    command,
    command_handler,
    guard,
    guard_input,
    instance,
    query,
    query_handler,
)
from fidem.core import Codec, JsonSchema, JsonValue, Serializer
from fidem.ext.dashboard.agent import AGENT_NAME, DashboardAgent
from fidem.ext.dashboard.execution import MAX_RESULT_SIZE
from fidem.ext.dashboard.protocol import (
    EXECUTE,
    EXECUTION_NOT_ALLOWED,
    INTERNAL_ERROR,
    INVALID_PARAMS,
    MESSAGE_NOT_FOUND,
    OPERATION_FAILED,
    SUBSCRIBE,
    ExecuteResult,
    Metrics,
    Operation,
    Operations,
)
from fidem.ext.pydantic import PydanticSerializer
from tests.applications import make_fidem
from tests.unit.dashboard.declarations import Opaque, hold, ping, unfixed, wait_for_release
from tests.unit.dashboard.server import TOKEN, FakeDashboard, is_final, next_item, next_matching, request

pytestmark = pytest.mark.timeout(15)

VALID_TOKEN = "valid"
LONG_ERROR_TOKEN = "long"


# ── The application of the tests ──────────────────────────
@guard_input("access_token")
@dataclass(frozen=True, slots=True)
class AccessToken:
    raw: str


@dataclass(frozen=True, slots=True)
class User:
    name: str


class AuthenticationError(Exception):
    pass


@guard
def current_user(token: AccessToken) -> User:
    if token.raw == LONG_ERROR_TOKEN:
        raise AuthenticationError("x" * 2000)
    if token.raw != VALID_TOKEN:
        raise AuthenticationError("Invalid token")
    return User("alice")


@dataclass(frozen=True, slots=True)
class Greeting:
    text: str
    sender: str


@command("greet")
@dataclass(frozen=True, slots=True)
class Greet(Command[Greeting]):
    name: str


@command_handler
def greet(user: User, command: Greet) -> Greeting:
    return Greeting(text=f"Hello, {command.name}", sender=user.name)


@query("huge")
@dataclass(frozen=True, slots=True)
class Huge(Query[str]):
    pass


@query_handler
def huge(query: Huge) -> str:
    return "x" * MAX_RESULT_SIZE


@query("find_opaque")
@dataclass(frozen=True, slots=True)
class FindOpaque(Query[str]):
    opaque: Opaque


@query_handler
def find_opaque(query: FindOpaque) -> str:
    return "found"


@query("make_opaque")
@dataclass(frozen=True, slots=True)
class MakeOpaque(Query[Opaque]):
    pass


@query_handler
def make_opaque(query: MakeOpaque) -> Opaque:
    return Opaque()


class _BrokenDecoding[T](Codec[T]):
    def __init__(self, codec: Codec[T]) -> None:
        self._codec: Codec[T] = codec

    @override
    def to_json_value(self, value: T) -> JsonValue:
        return self._codec.to_json_value(value)

    @override
    def from_json_value(self, data: JsonValue) -> T:
        raise RuntimeError("the serializer is broken")

    @override
    def to_json(self, value: T) -> bytes:
        return self._codec.to_json(value)

    @override
    def from_json(self, data: bytes | str) -> T:
        raise RuntimeError("the serializer is broken")

    @override
    def json_schema(self) -> JsonSchema:
        return self._codec.json_schema()


class BrokenSerializer(Serializer):
    """Decodes nothing, as a serializer with a bug."""

    @override
    def _make_codec(self, type_: object) -> Codec[Any]:
        return _BrokenDecoding(PydanticSerializer().codec(type_))


def make_app(
    url: str,
    *,
    allow_execute: bool = True,
    release: Event | None = None,
    serializer: Serializer | None = None,
) -> Fidem:
    definitions: list[Definition] = [
        AccessToken,
        current_user,
        greet,
        ping,
        wait_for_release,
        hold,
        huge,
        unfixed,
        find_opaque,
        make_opaque,
        instance(Event() if release is None else release),
        instance(PydanticSerializer() if serializer is None else serializer, type=Serializer),
        DashboardAgent(url=url, token=TOKEN, allow_execute=allow_execute),
    ]
    return make_fidem(definitions=definitions)


def execute(
    name: str,
    *,
    version: int = 1,
    message: Mapping[str, Any] | None = None,
    inputs: Mapping[str, Any] | None = None,
    idempotency_key: str | None = None,
    request_id: int = 30,
) -> str:
    params: dict[str, Any] = {
        "name": name,
        "version": version,
        "message": {} if message is None else message,
        "inputs": {} if inputs is None else inputs,
    }
    if idempotency_key is not None:
        params["idempotency_key"] = idempotency_key
    return request(EXECUTE, params, request_id)


def greet_alice(*, token: str = VALID_TOKEN) -> str:
    return execute("greet", message={"name": "Bob"}, inputs={"access_token": {"raw": token}})


async def subscribe_to_operation(dashboard: FakeDashboard, operation_id: int) -> Operation:
    """The final notification of the operation."""
    await dashboard.send(request(SUBSCRIBE, {"topic": {"kind": "operation", "id": operation_id}}, request_id=40))
    return await next_matching(dashboard.operation, is_final)


async def operations(dashboard: FakeDashboard) -> Operations:
    await dashboard.send(request(SUBSCRIBE, {"topic": {"kind": "operations"}}, request_id=41))
    return await next_item(dashboard.operations)


def has_finished_wait(metrics: Metrics) -> bool:
    return any(operation["name"] == "wait" and operation["succeeded"] == 1 for operation in metrics["operations"])


def is_running_wait(metrics: Metrics) -> bool:
    return any(
        operation["name"] == "wait" and operation["started"] > operation["succeeded"]
        for operation in metrics["operations"]
    )


# ── Tests ─────────────────────────────────────────────────
class TestSuccess:
    async def test_runs_command_with_input_and_encodes_result(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(greet_alice())
            result: ExecuteResult = reply["result"]
            operation = await subscribe_to_operation(dashboard, result["operation"])

        assert reply["id"] == 30
        assert (result["result"], result["result_error"]) == ({"text": "Hello, Bob", "sender": "alice"}, None)
        assert operation["operation"]["name"] == "greet"
        assert operation["operation"]["status"] == "succeeded"
        assert operation["operation"]["message_id"] == result["message_id"]

    async def test_runs_query(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("ping"))

        assert reply["result"]["result"] == "pong"

    async def test_derives_message_id_from_idempotency_key(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            first = await dashboard.send(execute("ping", idempotency_key="key"))
            repeated = await dashboard.send(execute("ping", idempotency_key="key"))
            other = await dashboard.send(execute("ping"))

        assert first["result"]["message_id"] == repeated["result"]["message_id"] != other["result"]["message_id"]
        assert first["result"]["operation"] != repeated["result"]["operation"]

    async def test_sends_null_for_result_left_type_variable(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("generic"))

        assert (reply["result"]["result"], reply["result"]["result_error"]) == (
            None,
            "The result is the type variable ResultT",
        )

    async def test_sends_null_for_result_without_codec(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("make_opaque"))

        assert reply["result"]["result"] is None
        assert reply["result"]["result_error"].startswith("PydanticSchemaGenerationError: ")

    async def test_sends_null_for_result_longer_than_limit(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("huge"))

        assert reply["result"]["result"] is None
        assert reply["result"]["result_error"] == (
            f"The JSON of the result is {MAX_RESULT_SIZE + 2} bytes, longer than {MAX_RESULT_SIZE}"
        )
        assert reply["result"]["operation"] >= 1


class TestRefusal:
    async def test_refuses_when_not_allowed(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url, allow_execute=False):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("ping"))
            listed = await operations(dashboard)

        assert reply["error"]["code"] == EXECUTION_NOT_ALLOWED
        assert listed["operations"] == []

    @pytest.mark.parametrize(
        argnames="message",
        argvalues=[
            pytest.param(execute("unknown"), id="name"),
            pytest.param(execute("ping", version=2), id="version"),
        ],
    )
    async def test_refuses_unknown_message(self, dashboard: FakeDashboard, message: str) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(message)

        assert reply["error"]["code"] == MESSAGE_NOT_FOUND

    @pytest.mark.parametrize(
        argnames=("message", "reason"),
        argvalues=[
            pytest.param(request(EXECUTE, {"name": "ping"}), "execute takes", id="params"),
            pytest.param(request(EXECUTE, ["ping", 1]), "execute takes", id="params_list"),
            pytest.param(execute("ping", inputs={"session": {}}), "unknown inputs: session", id="unknown_input"),
            pytest.param(
                execute("ping", inputs={"access_token": {"raw": VALID_TOKEN}}),
                "inputs the operation does not need: access_token",
                id="unneeded_input",
            ),
            pytest.param(execute("greet", message={"name": "Bob"}), "missing inputs: access_token", id="missing_input"),
            pytest.param(
                execute("greet", message={"name": 1}, inputs={"access_token": {"raw": VALID_TOKEN}}),
                "the message: ValidationError",
                id="message",
            ),
            pytest.param(
                execute("greet", message={"name": "Bob"}, inputs={"access_token": {}}),
                "the input access_token: ValidationError",
                id="input",
            ),
            pytest.param(
                execute("find_opaque", message={"opaque": {}}),
                "the serializer has no codec of the message: PydanticSchemaGenerationError",
                id="no_codec",
            ),
            pytest.param(execute("ping", idempotency_key=""), "the idempotency key is empty", id="empty_key"),
            pytest.param(
                request(EXECUTE, {"name": "ping", "version": 1, "message": {}, "inputs": {}, "idempotency_key": 1}),
                "the idempotency key is not a string",
                id="key_type",
            ),
        ],
    )
    async def test_refuses_invalid_params_before_operation(
        self,
        dashboard: FakeDashboard,
        message: str,
        reason: str,
    ) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(message)
            listed = await operations(dashboard)

        assert reply["error"]["code"] == INVALID_PARAMS
        assert reply["error"]["message"].startswith(f"Invalid params: {reason}")
        assert listed["operations"] == []

    async def test_answers_internal_error_when_serializer_fails(
        self,
        dashboard: FakeDashboard,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        async with make_app(dashboard.url, serializer=BrokenSerializer()):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(execute("ping"))

        assert reply["error"]["code"] == INTERNAL_ERROR
        assert any(record.exc_info is not None for record in caplog.records)


class TestFailure:
    async def test_answers_exception_of_guard_with_operation(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(greet_alice(token="wrong"))
            failure = reply["error"]["data"]
            operation = await subscribe_to_operation(dashboard, failure["operation"])

        assert reply["error"]["code"] == OPERATION_FAILED
        assert (failure["type"], failure["message"]) == (
            "tests.unit.dashboard.test_execution.AuthenticationError",
            "Invalid token",
        )
        assert operation["operation"]["status"] == "failed"
        assert operation["operation"]["message_id"] == failure["message_id"]

    async def test_cuts_long_text_of_exception(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(greet_alice(token=LONG_ERROR_TOKEN))

        assert reply["error"]["data"]["message"] == f"{'x' * 1000}…"


class TestConcurrency:
    async def test_answers_other_requests_and_sends_metrics_while_operation_runs(
        self,
        dashboard: FakeDashboard,
    ) -> None:
        release = Event()
        async with make_app(dashboard.url, release=release):
            await next_item(dashboard.hellos)

            ping_reply = await dashboard.send(execute("wait", request_id=31), execute("ping", request_id=32))
            await next_matching(dashboard.metrics, is_running_wait)
            release.set()
            wait_reply = await dashboard.reply()

        assert (ping_reply["id"], ping_reply["result"]["result"]) == (32, "pong")
        assert (wait_reply["id"], wait_reply["result"]["result"]) == (31, "released")

    async def test_finishes_operation_after_lost_connection(self, dashboard: FakeDashboard) -> None:
        release = Event()
        async with make_app(dashboard.url, release=release):
            await next_item(dashboard.hellos)
            await dashboard.send(execute("wait", request_id=31), execute("ping", request_id=32))

            await dashboard.drop_connections()
            await next_item(dashboard.hellos)
            release.set()
            await next_matching(dashboard.metrics, has_finished_wait)
            listed = await operations(dashboard)

        assert [(operation["name"], operation["status"]) for operation in listed["operations"]] == [
            ("wait", "succeeded"),
            ("ping", "succeeded"),
        ]

    async def test_stop_cancels_execution(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)
            await dashboard.send(execute("wait", request_id=31), execute("ping", request_id=32))
            [execution] = [task for task in all_tasks() if task.get_name() == f"{AGENT_NAME}.execute"]

        assert execution.cancelled()


class TestJournal:
    async def test_writes_one_line_without_message_and_inputs(
        self,
        dashboard: FakeDashboard,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(INFO, logger="fidem.ext.dashboard.execution")
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(greet_alice())
            refused = await dashboard.send(execute("unknown"))

        [success, refusal] = [record.message for record in caplog.records if record.name.endswith("execution")]
        assert (
            success == f"The dashboard executed greet version 1, message id {reply['result']['message_id']}: succeeded"
        )
        assert refusal == (
            f"The dashboard executed unknown version 1, message id None: refused with the error {MESSAGE_NOT_FOUND}"
        )
        assert refused["error"]["code"] == MESSAGE_NOT_FOUND
        assert VALID_TOKEN not in success
        assert "Bob" not in success
