from asyncio import Barrier, CancelledError, Event, create_task
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, MutableSequence
from contextlib import ExitStack
from dataclasses import dataclass
from typing import Any, override
from uuid import uuid4

import pytest

from fidem.core.di.effects import EffectDependencyDef, EffectDependencyLifetime
from fidem.core.effects import Effectful
from fidem.core.environment import EffectDef, EnvironmentImpl, Operation, OperationKind, OperationObserver
from fidem.core.guards import GuardDef, GuardInputDef, MissingGuardInputError
from fidem.core.messages import MessageId, QueryEffect, StagedEffectful, StagedHandler
from fidem.core.operation_engine.errors import (
    EventHandlerNotDefinedError,
    EventNotDefinedError,
    MessageNotDefinedError,
)
from tests.effects import TestInternalEffect
from tests.messages import OtherEvent, TestCommand, TestEvent, TestQuery
from tests.unit.environment.helpers import Resource, make_operation_engine


@dataclass(frozen=True, slots=True)
class Call:
    observer: str
    method: str
    operation: Operation
    error: BaseException | None = None


class RecordingObserver(OperationObserver):
    def __init__(self, calls: MutableSequence[Call], name: str = "observer") -> None:
        self._calls: MutableSequence[Call] = calls
        self._name: str = name

    @override
    def operation_started(self, operation: Operation) -> None:
        self._calls.append(Call(observer=self._name, method="started", operation=operation))

    @override
    def operation_finished(self, operation: Operation, error: BaseException | None) -> None:
        self._calls.append(Call(observer=self._name, method="finished", operation=operation, error=error))


class FailingObserver(RecordingObserver):
    @override
    def operation_started(self, operation: Operation) -> None:
        super().operation_started(operation)
        raise ValueError("observer_error")

    @override
    def operation_finished(self, operation: Operation, error: BaseException | None) -> None:
        super().operation_finished(operation, error)
        raise ValueError("observer_error")


@dataclass(frozen=True, slots=True)
class AccessToken:
    raw: str


@dataclass(frozen=True, slots=True)
class User:
    name: str


def handle_internal_effect() -> StagedEffectful[str]:
    return (yield TestInternalEffect())


async def return_result() -> str:
    return "result"


def make_environment(
    effect_handler: Callable[..., Awaitable[str]] = return_result,
    command_handler: StagedHandler[str] = handle_internal_effect,
    guard_defs: Collection[GuardDef[Any] | GuardInputDef[Any]] = (),
    dependency_defs: Collection[EffectDependencyDef[Any]] = (),
) -> EnvironmentImpl:
    """By default the command yields one internal effect, and the result of its handler is the result of the command."""
    return EnvironmentImpl(
        operation_engine=make_operation_engine(command_handler, guard_defs),
        effect_defs=[EffectDef("test_internal", TestInternalEffect, effect_handler)],
        dependency_defs=dependency_defs,
    )


class UndeclaredCommand(TestCommand):
    pass


async def handle_undeclared_command(environment: EnvironmentImpl) -> None:
    await environment.handle(UndeclaredCommand())


async def deliver_undeclared_event(environment: EnvironmentImpl) -> None:
    await environment.deliver(OtherEvent(), "handler", str(uuid4()))


async def deliver_to_undeclared_handler(environment: EnvironmentImpl) -> None:
    await environment.deliver(TestEvent(), "undeclared", str(uuid4()))


def describe(calls: Collection[Call]) -> list[tuple[str, str, OperationKind, str]]:
    return [(call.observer, call.method, call.operation.kind, call.operation.name) for call in calls]


class TestOperations:
    async def test_reports_start_and_finish_of_command_with_kind_name_and_message_id(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestCommand())

        assert describe(calls) == [
            ("observer", "started", OperationKind.COMMAND_HANDLER, "test_command"),
            ("observer", "finished", OperationKind.COMMAND_HANDLER, "test_command"),
        ]
        assert calls[0].operation is calls[1].operation
        assert calls[1].error is None

    async def test_reports_query(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestQuery())

        assert describe(calls) == [
            ("observer", "started", OperationKind.QUERY_HANDLER, "test_query"),
            ("observer", "finished", OperationKind.QUERY_HANDLER, "test_query"),
        ]

    async def test_reports_event_handler_named_by_event_and_handler_with_message_id_of_delivery(self) -> None:
        calls: MutableSequence[Call] = []
        message_id = str(uuid4())
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.deliver(TestEvent(), "handler", message_id)

        assert describe(calls) == [
            ("observer", "started", OperationKind.EVENT_HANDLER, "test_event.handler"),
            ("observer", "finished", OperationKind.EVENT_HANDLER, "test_event.handler"),
        ]
        assert calls[0].operation.message_id == MessageId(message_id)

    async def test_passes_message_id_of_operation(self) -> None:
        async def handler(message_id: MessageId) -> str:
            message_ids.append(message_id)
            return "effect_result"

        calls: MutableSequence[Call] = []
        message_ids: MutableSequence[MessageId] = []
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestCommand(), message_id="client_key")

        assert [call.operation.message_id for call in calls] == [message_ids[0], message_ids[0]]

    async def test_reports_concurrent_runs_with_same_message_id_as_different_operations(self) -> None:
        async def handler() -> str:
            await both_started.wait()
            return "effect_result"

        calls: MutableSequence[Call] = []
        both_started = Barrier(2)
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                first = create_task(environment.handle(TestCommand(), message_id="client_key"))
                second = create_task(environment.handle(TestCommand(), message_id="client_key"))
                await first
                await second

        first_operation = calls[0].operation
        second_operation = calls[1].operation
        assert first_operation.message_id == second_operation.message_id
        assert first_operation != second_operation
        assert [call.operation for call in calls if call.method == "finished"].count(first_operation) == 1


class TestErrors:
    async def test_reports_error_of_handler(self) -> None:
        async def handler() -> str:
            raise ValueError("handler_error")

        calls: MutableSequence[Call] = []
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with (
                environment.observe(RecordingObserver(calls)),
                pytest.raises(ValueError, match="handler_error") as exc_info,
            ):
                await environment.handle(TestCommand())

        assert calls[1].error is exc_info.value

    async def test_reports_error_of_guard(self) -> None:
        def authenticate() -> Effectful[User, QueryEffect]:
            raise PermissionError("guard_error")
            yield  # pyright: ignore[reportUnreachable] - makes the guard a generator

        def handler(user: User) -> StagedEffectful[str]:
            return user.name
            yield  # pyright: ignore[reportUnreachable] - makes the handler a generator

        calls: MutableSequence[Call] = []
        environment = make_environment(command_handler=handler, guard_defs=[GuardDef("authenticate", authenticate)])

        async with environment:
            with (
                environment.observe(RecordingObserver(calls)),
                pytest.raises(PermissionError, match="guard_error") as exc_info,
            ):
                await environment.handle(TestCommand())

        assert calls[1].error is exc_info.value

    async def test_reports_missing_guard_input(self) -> None:
        def authenticate(token: AccessToken) -> Effectful[User, QueryEffect]:
            return User(name=token.raw)
            yield  # pyright: ignore[reportUnreachable] - makes the guard a generator

        def handler(user: User) -> StagedEffectful[str]:
            return user.name
            yield  # pyright: ignore[reportUnreachable] - makes the handler a generator

        calls: MutableSequence[Call] = []
        environment = make_environment(
            command_handler=handler,
            guard_defs=[GuardDef("authenticate", authenticate), GuardInputDef("access_token", AccessToken)],
        )

        async with environment:
            with environment.observe(RecordingObserver(calls)), pytest.raises(MissingGuardInputError) as exc_info:
                await environment.handle(TestCommand())

        assert calls[1].error is exc_info.value

    async def test_reports_error_of_closing_message_scope(self) -> None:
        async def resource() -> AsyncGenerator[Resource]:
            yield Resource()
            raise ValueError("scope_error")

        async def handler(resource: Resource) -> str:
            return "effect_result"

        calls: MutableSequence[Call] = []
        environment = make_environment(
            effect_handler=handler,
            dependency_defs=[EffectDependencyDef("resource", resource, lifetime=EffectDependencyLifetime.MESSAGE)],
        )

        async with environment:
            with (
                environment.observe(RecordingObserver(calls)),
                pytest.raises(ValueError, match="scope_error") as exc_info,
            ):
                await environment.handle(TestCommand())

        assert calls[1].error is exc_info.value

    async def test_reports_cancellation_as_cancelled_error(self) -> None:
        async def handler() -> str:
            handler_started.set()
            await Event().wait()
            return "effect_result"

        calls: MutableSequence[Call] = []
        handler_started = Event()
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                task = create_task(environment.handle(TestCommand()))
                await handler_started.wait()
                task.cancel()
                with pytest.raises(CancelledError):
                    await task

        assert isinstance(calls[1].error, CancelledError)

    @pytest.mark.parametrize(
        argnames=("run", "error_type"),
        argvalues=[
            (handle_undeclared_command, MessageNotDefinedError),
            (deliver_undeclared_event, EventNotDefinedError),
            (deliver_to_undeclared_handler, EventHandlerNotDefinedError),
        ],
        ids=["undeclared_message", "undeclared_event", "undeclared_handler"],
    )
    async def test_raises_before_operation_for_undeclared_message_without_message_scope(
        self,
        run: Callable[[EnvironmentImpl], Awaitable[None]],
        error_type: type[Exception],
    ) -> None:
        async def resource() -> AsyncGenerator[Resource]:
            scopes.append(None)
            yield Resource()

        calls: MutableSequence[Call] = []
        scopes: MutableSequence[None] = []
        environment = make_environment(
            dependency_defs=[EffectDependencyDef("resource", resource, lifetime=EffectDependencyLifetime.MESSAGE)],
        )

        async with environment:
            with environment.observe(RecordingObserver(calls)), pytest.raises(error_type):
                await run(environment)

        assert calls == []
        assert scopes == []

    async def test_reports_nothing_for_invalid_message_id(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)), pytest.raises(ValueError, match="empty"):
                await environment.handle(TestCommand(), message_id="")

        assert calls == []


class TestObservers:
    async def test_calls_observers_in_order_of_connection_on_start_and_finish(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with (
                environment.observe(RecordingObserver(calls, "first")),
                environment.observe(RecordingObserver(calls, "second")),
            ):
                await environment.handle(TestCommand())

        assert [(call.observer, call.method) for call in calls] == [
            ("first", "started"),
            ("second", "started"),
            ("first", "finished"),
            ("second", "finished"),
        ]

    async def test_calls_observer_twice_when_it_is_connected_twice(self) -> None:
        calls: MutableSequence[Call] = []
        observer = RecordingObserver(calls)
        environment = make_environment()

        async with environment:
            with environment.observe(observer), environment.observe(observer):
                await environment.handle(TestCommand())

        assert [call.method for call in calls] == ["started", "started", "finished", "finished"]

    async def test_does_not_call_observer_after_exit_from_observe(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestCommand())
            await environment.handle(TestCommand())

        assert [call.method for call in calls] == ["started", "finished"]

    async def test_sees_operations_when_connected_before_start(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        with environment.observe(RecordingObserver(calls)):
            async with environment:
                await environment.handle(TestCommand())

        assert [call.method for call in calls] == ["started", "finished"]

    async def test_does_not_report_finish_to_observer_connected_during_operation(self) -> None:
        async def handler() -> str:
            stack.enter_context(environment.observe(RecordingObserver(calls, "late")))
            return "effect_result"

        calls: MutableSequence[Call] = []
        stack = ExitStack()
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with environment.observe(RecordingObserver(calls, "early")), stack:
                await environment.handle(TestCommand())

        assert [(call.observer, call.method) for call in calls] == [("early", "started"), ("early", "finished")]

    async def test_does_not_report_finish_to_observer_disconnected_during_operation(self) -> None:
        async def handler() -> str:
            stack.close()
            return "effect_result"

        calls: MutableSequence[Call] = []
        stack = ExitStack()
        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            stack.enter_context(environment.observe(RecordingObserver(calls)))
            await environment.handle(TestCommand())

        assert [call.method for call in calls] == ["started"]


class TestObserverErrors:
    async def test_logs_error_of_observer_and_keeps_result_of_operation(self, caplog: pytest.LogCaptureFixture) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(FailingObserver(calls)):
                result = await environment.handle(TestCommand())

        assert result == "result"
        assert [(record.name, record.exc_info is not None) for record in caplog.records] == [
            ("fidem.core.environment", True),
            ("fidem.core.environment", True),
        ]

    async def test_reports_finish_and_calls_next_observer_after_error_of_observer(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with (
                environment.observe(FailingObserver(calls, "failing")),
                environment.observe(RecordingObserver(calls, "next")),
            ):
                await environment.handle(TestCommand())

        assert [(call.observer, call.method) for call in calls] == [
            ("failing", "started"),
            ("next", "started"),
            ("failing", "finished"),
            ("next", "finished"),
        ]

    async def test_keeps_error_of_operation_when_observer_fails(self) -> None:
        async def handler() -> str:
            raise KeyError("handler_error")

        environment = make_environment(
            effect_handler=handler,
        )

        async with environment:
            with environment.observe(FailingObserver([])), pytest.raises(KeyError, match="handler_error"):
                await environment.handle(TestCommand())


class TestDefaultObserver:
    async def test_does_nothing_by_default(self) -> None:
        environment = make_environment()

        async with environment:
            with environment.observe(OperationObserver()):
                result = await environment.handle(TestCommand())

        assert result == "result"
