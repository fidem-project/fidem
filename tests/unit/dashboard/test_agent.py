from asyncio import Event, all_tasks, create_task, sleep, timeout
from http import HTTPStatus
from logging import DEBUG, WARNING
from os import getpid
from socket import gethostname, socket

import pytest
from fastapi import FastAPI

from fidem import (
    Fidem,
    instance,
)
from fidem.core import DependencyNotFoundError
from fidem.ext.dashboard.agent import AGENT_NAME, DashboardAgent
from fidem.ext.dashboard.manifest import build_manifest, manifest_hash
from fidem.ext.dashboard.protocol import (
    GET_MANIFEST,
    INVALID_PARAMS,
    INVALID_REQUEST,
    METHOD_NOT_FOUND,
    OPERATION_NOT_FOUND,
    PARSE_ERROR,
    SUBSCRIBE,
    UNSUBSCRIBE,
    HelloParams,
    Manifest,
    Metrics,
    Operations,
)
from fidem.ext.fastapi import lifespan
from fidem.ext.pydantic import PydanticSerializer
from tests.applications import TEST_NAME, TEST_ROLE, TEST_VERSION, make_fidem
from tests.unit.dashboard.declarations import Ping, Wait, hold, ping, wait_for_release
from tests.unit.dashboard.server import (
    METRICS_PERIOD,
    TOKEN,
    FakeDashboard,
    is_final,
    next_item,
    next_matching,
    request,
)

pytestmark = pytest.mark.timeout(15)


def make_app(url: str, token: str = TOKEN, release: Event | None = None, *, allow_execute: bool = False) -> Fidem:
    return make_fidem(
        definitions=[
            ping,
            wait_for_release,
            hold,
            instance(Event() if release is None else release),
            instance(PydanticSerializer()),
            DashboardAgent(url=url, token=token, allow_execute=allow_execute),
        ],
    )


def expected_manifest(fidem: Fidem) -> Manifest:
    return build_manifest(fidem.model, PydanticSerializer())


def unused_url() -> str:
    """The address of a port that nobody listens to."""
    with socket() as unused:
        unused.bind(("127.0.0.1", 0))
        host, port = unused.getsockname()
    return f"ws://{host}:{port}"


async def wait_agent_stopped() -> None:
    """Waits for the task of the agent, a stopped agent has none."""
    agents = [task for task in all_tasks() if task.get_name() == AGENT_NAME]
    async with timeout(5):
        for task in agents:
            await task


class TestHello:
    async def test_introduces_process_and_its_manifest(self, dashboard: FakeDashboard) -> None:
        fidem = make_app(dashboard.url)

        async with fidem:
            hello = await next_item(dashboard.hellos)

        assert hello == HelloParams(
            application=TEST_NAME,
            version=TEST_VERSION,
            role=TEST_ROLE,
            instance=f"{gethostname()}:{getpid()}",
            manifest_hash=manifest_hash(expected_manifest(fidem)),
            allow_execute=False,
        )

    async def test_tells_that_execution_is_allowed(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url, allow_execute=True):
            hello = await next_item(dashboard.hellos)

        assert hello.get("allow_execute")

    async def test_sends_manifest_the_server_asks_for(self, dashboard: FakeDashboard) -> None:
        fidem = make_app(dashboard.url)

        async with fidem:
            await next_item(dashboard.hellos)

        assert dashboard.manifests.get_nowait() == expected_manifest(fidem)

    async def test_does_not_send_manifest_the_server_knows(self, dashboard: FakeDashboard) -> None:
        fidem = make_app(dashboard.url)
        dashboard.known_hashes.add(manifest_hash(expected_manifest(fidem)))

        async with fidem:
            await next_item(dashboard.hellos)

        assert dashboard.manifests.empty()


class TestStart:
    async def test_runs_without_server(self) -> None:
        async with make_app(unused_url()) as fidem:
            assert await fidem.handle(Ping()) == "pong"

    async def test_requires_serializer(self) -> None:
        with pytest.raises(DependencyNotFoundError):
            make_fidem(definitions=[DashboardAgent(url="ws://unused", token=TOKEN)])

    async def test_connects_from_web_process(self, dashboard: FakeDashboard) -> None:
        app = FastAPI()

        async with lifespan(make_app(dashboard.url))(app):
            hello = await next_item(dashboard.hellos)

        assert hello["role"] == TEST_ROLE


class TestConnection:
    async def test_reconnects_after_lost_connection(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)
            await dashboard.drop_connections()

            hello = await next_item(dashboard.hellos)

        assert hello["role"] == TEST_ROLE

    async def test_closes_connection_on_stop(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

        assert await next_item(dashboard.closes) == 1000

    async def test_retries_rejected_token_and_warns_once(
        self,
        dashboard: FakeDashboard,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(DEBUG, logger="fidem.ext.dashboard.agent")

        async with make_app(dashboard.url, token="wrong"):
            # The agent logs the second failure before the third attempt.
            statuses = [await next_item(dashboard.handshakes) for _ in range(3)]

        assert statuses == [HTTPStatus.UNAUTHORIZED] * 3
        assert [record.levelno for record in caplog.records if "rejected the token" in record.message][:2] == [
            WARNING,
            DEBUG,
        ]

    async def test_reconnects_after_rejected_hello(self, caplog: pytest.LogCaptureFixture) -> None:
        async with FakeDashboard(hello_answer="error") as dashboard, make_app(dashboard.url):
            statuses = [await next_item(dashboard.handshakes) for _ in range(2)]

        assert statuses == [HTTPStatus.SWITCHING_PROTOCOLS] * 2
        assert any("rejected hello" in record.message for record in caplog.records)

    async def test_stops_on_other_protocol_version(self, caplog: pytest.LogCaptureFixture) -> None:
        async with FakeDashboard(subprotocol="fidem-dashboard.0") as dashboard, make_app(dashboard.url):
            await next_item(dashboard.closes)
            await wait_agent_stopped()

        assert dashboard.handshakes.qsize() == 1
        assert any(record.levelno == WARNING and "does not speak" in record.message for record in caplog.records)


class TestRequests:
    async def test_answers_unknown_method_with_error(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send('{"jsonrpc": "2.0", "id": 7, "method": "unknown"}')

        assert reply["id"] == 7
        assert reply["error"]["code"] == METHOD_NOT_FOUND

    async def test_answers_manifest_with_params_with_error(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(f'{{"jsonrpc": "2.0", "id": 8, "method": "{GET_MANIFEST}", "params": [1]}}')

        assert reply["error"]["code"] == INVALID_PARAMS

    async def test_answers_invalid_request_with_error(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send('{"jsonrpc": "2.0", "id": 9}')

        assert (reply["id"], reply["error"]["code"]) == (None, INVALID_REQUEST)

    async def test_does_not_answer_notification(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            # The reply to the request after the notification is the first one.
            reply = await dashboard.send(
                '{"jsonrpc": "2.0", "method": "notice"}', '{"jsonrpc": "2.0", "id": 10, "method": "x"}'
            )

        assert reply["id"] == 10

    async def test_answers_text_that_is_not_json_with_error(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send("not json")

        assert (reply["id"], reply["error"]["code"]) == (None, PARSE_ERROR)


def has_operations(message: Metrics | Operations) -> bool:
    return bool(message["operations"])


def is_full(metrics: Metrics) -> bool:
    return metrics["full"]


class TestMetrics:
    async def test_sends_full_snapshot_then_changes(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            first = await next_item(dashboard.metrics)
            await fidem.handle(Ping())
            changes = await next_matching(dashboard.metrics, has_operations)

        assert (first["full"], first["operations"]) == (True, [])
        assert "duration_buckets" in first
        assert not changes["full"]
        assert [(metrics["kind"], metrics["name"], metrics["succeeded"]) for metrics in changes["operations"]] == [
            ("query_handler", "ping", 1)
        ]

    async def test_starts_each_connection_with_full_snapshot(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await fidem.handle(Ping())
            await next_matching(dashboard.metrics, has_operations)
            await dashboard.drop_connections()
            await next_item(dashboard.hellos)
            # The snapshots of the lost connection may still wait in the queue.
            full = await next_matching(dashboard.metrics, is_full)
            await fidem.handle(Ping())
            changes = await next_matching(dashboard.metrics, has_operations)

        assert [operation["started"] for operation in full["operations"]] == [1]
        assert [operation["started"] for operation in changes["operations"]] == [2]

    async def test_sends_nothing_before_answer_to_hello(self) -> None:
        async with (
            FakeDashboard(hello_answer="none") as dashboard,
            make_app(dashboard.url),
        ):
            await next_item(dashboard.hellos)
            await sleep(METRICS_PERIOD * 10)

        assert dashboard.metrics.empty()

    async def test_reconnects_after_failure_of_metrics(
        self,
        dashboard: FakeDashboard,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        def fail() -> int:
            raise RuntimeError("metrics")

        monkeypatch.setattr("fidem.ext.dashboard.metrics._memory_bytes", fail)

        async with make_app(dashboard.url):
            hellos = [await next_item(dashboard.hellos) for _ in range(2)]

        assert len(hellos) == 2
        assert any(record.exc_text and "RuntimeError: metrics" in record.exc_text for record in caplog.records)


def subscribe(topic: object, request_id: int = 20, method: str = SUBSCRIBE) -> str:
    return request(method, {"topic": topic}, request_id)


OPERATIONS_TOPIC = {"kind": "operations"}


class TestSubscriptions:
    async def test_sends_full_list_then_changes(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await fidem.handle(Ping())

            reply = await dashboard.send(subscribe(OPERATIONS_TOPIC))
            full = await next_item(dashboard.operations)
            await fidem.handle(Ping())
            changes = await next_item(dashboard.operations)

        assert reply == {"jsonrpc": "2.0", "id": 20, "result": None}
        assert (full["full"], [operation["id"] for operation in full["operations"]]) == (True, [1])
        assert (changes["full"], [(operation["id"], operation["name"]) for operation in changes["operations"]]) == (
            False,
            [(2, "ping")],
        )

    async def test_sends_steps_of_running_operation_until_it_finishes(self, dashboard: FakeDashboard) -> None:
        release = Event()
        async with make_app(dashboard.url, release=release) as fidem:
            await next_item(dashboard.hellos)
            waiting = create_task(fidem.handle(Wait()))
            await dashboard.send(subscribe(OPERATIONS_TOPIC))
            await next_matching(dashboard.operations, has_operations)

            await dashboard.send(subscribe({"kind": "operation", "id": 1}))
            full = await next_item(dashboard.operation)
            release.set()
            await waiting
            final = await next_matching(dashboard.operation, is_final)
            await sleep(METRICS_PERIOD * 5)

        assert full["full"]
        assert full["operation"]["status"] == "running"
        assert full["steps"][0]["kind"] == "query_handler"
        assert final["operation"]["status"] == "succeeded"
        assert dashboard.operation.empty()

    async def test_sends_final_state_of_finished_operation(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await fidem.handle(Ping())

            reply = await dashboard.send(subscribe({"kind": "operation", "id": 1}))
            final = await next_item(dashboard.operation)
            await sleep(METRICS_PERIOD * 5)

        assert reply["result"] is None
        assert (final["full"], final["operation"]["status"]) == (True, "succeeded")
        assert dashboard.operation.empty()

    async def test_sends_full_state_again_on_repeated_subscribe(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await fidem.handle(Ping())

            await dashboard.send(subscribe(OPERATIONS_TOPIC))
            first = await next_item(dashboard.operations)
            await dashboard.send(subscribe(OPERATIONS_TOPIC, request_id=21))
            second = await next_item(dashboard.operations)

        assert first == second

    async def test_stops_after_unsubscribe(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await dashboard.send(subscribe(OPERATIONS_TOPIC))
            await next_item(dashboard.operations)

            reply = await dashboard.send(subscribe(OPERATIONS_TOPIC, request_id=21, method=UNSUBSCRIBE))
            await fidem.handle(Ping())
            await sleep(METRICS_PERIOD * 5)

        assert reply == {"jsonrpc": "2.0", "id": 21, "result": None}
        assert dashboard.operations.empty()

    async def test_answers_unsubscribe_without_subscription(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(subscribe({"kind": "operation", "id": 5}, method=UNSUBSCRIBE))

        assert reply["result"] is None

    async def test_answers_unknown_operation_with_error(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(subscribe({"kind": "operation", "id": 1}))

        assert reply["error"]["code"] == OPERATION_NOT_FOUND

    @pytest.mark.parametrize(
        "params",
        [
            None,
            {},
            {"topic": "operations"},
            {"topic": {"kind": "metrics"}},
            {"topic": {"kind": "operation"}},
            {"topic": {"kind": "operation", "id": "1"}},
            {"topic": {"kind": "operation", "id": True}},
        ],
    )
    async def test_answers_invalid_topic_with_error(self, dashboard: FakeDashboard, params: object) -> None:
        async with make_app(dashboard.url):
            await next_item(dashboard.hellos)

            reply = await dashboard.send(request(SUBSCRIBE, params, request_id=22))

        assert reply["error"]["code"] == INVALID_PARAMS

    async def test_forgets_subscriptions_on_reconnection(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await dashboard.send(subscribe(OPERATIONS_TOPIC))
            await next_item(dashboard.operations)
            await dashboard.drop_connections()
            await next_item(dashboard.hellos)
            # The notifications of the lost connection may still wait in the queue.
            while not dashboard.operations.empty():
                dashboard.operations.get_nowait()

            await fidem.handle(Ping())
            await sleep(METRICS_PERIOD * 5)

        assert dashboard.operations.empty()

    async def test_sends_nothing_before_answer_to_hello(self) -> None:
        async with (
            FakeDashboard(hello_answer="none") as dashboard,
            make_app(dashboard.url) as fidem,
        ):
            await next_item(dashboard.hellos)
            reply = await dashboard.send(subscribe(OPERATIONS_TOPIC))
            await fidem.handle(Ping())
            await sleep(METRICS_PERIOD * 5)

        assert reply["result"] is None
        assert dashboard.operations.empty()

    async def test_sends_no_feed_without_subscriptions(self, dashboard: FakeDashboard) -> None:
        async with make_app(dashboard.url) as fidem:
            await next_item(dashboard.hellos)
            await fidem.handle(Ping())
            await next_matching(dashboard.metrics, has_operations)

        assert (dashboard.operations.empty(), dashboard.operation.empty()) == (True, True)
