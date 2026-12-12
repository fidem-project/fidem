from asyncio import Barrier, CancelledError, Event, create_task, gather, sleep
from collections.abc import AsyncGenerator, Awaitable, Callable, Collection, MutableSequence, Sequence
from contextlib import ExitStack
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, override
from uuid import uuid4

import pytest

from fidem.core.di.effects import EffectDependencyDef, EffectDependencyLifetime
from fidem.core.effects import Effectful, InternalEffect
from fidem.core.environment import (
    CallNext,
    EffectDef,
    EffectMiddleware,
    EffectNotDefinedError,
    EnvironmentImpl,
    OperationObserver,
    Step,
)
from fidem.core.guards import GuardDef, GuardInputDef, MissingGuardInputError
from fidem.core.messages import (
    AtomicEffectful,
    MessageId,
    QueryEffect,
    StagedEffectful,
    StagedHandler,
)
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.definitions import (
    AtomicCommandDef,
    CommandDef,
    EventDef,
    MessageMiddleware,
    MessageMiddlewareEffectful,
    Proceed,
    StagedCommandDef,
    StagedEventHandlerDef,
)
from fidem.core.operation_engine.engine import OperationEngineImpl
from fidem.core.operation_engine.errors import (
    EventHandlerNotDefinedError,
    EventNotDefinedError,
    MessageNotDefinedError,
    UnsupportedEventError,
)
from fidem.core.operation_engine.instructions import EffectCall, StepKind
from fidem.core.outbox import WRITE_OUTBOX_EFFECT_NAME, WriteOutboxEffect
from fidem.core.transactions import WriteTransaction, WriteTransactionEffectful
from tests.effects import TestDatabaseWriteEffect, TestExternalReadEffect, TestInternalEffect
from tests.messages import OtherEvent, TestCommand, TestEvent, TestQuery
from tests.transactions import write_transaction
from tests.unit.environment.helpers import Resource, handle_event, make_operation_engine


@dataclass(frozen=True, slots=True)
class Call:
    observer: str
    method: str
    step: Step
    error: BaseException | None = None


class RecordingObserver(OperationObserver):
    def __init__(self, calls: MutableSequence[Call], name: str = "observer") -> None:
        self._calls: MutableSequence[Call] = calls
        self._name: str = name

    @override
    def step_started(self, step: Step) -> None:
        self._calls.append(Call(observer=self._name, method="started", step=step))

    @override
    def step_finished(self, step: Step, error: BaseException | None) -> None:
        self._calls.append(Call(observer=self._name, method="finished", step=step, error=error))


class FailingObserver(RecordingObserver):
    @override
    def step_started(self, step: Step) -> None:
        super().step_started(step)
        raise ValueError("observer_error")

    @override
    def step_finished(self, step: Step, error: BaseException | None) -> None:
        super().step_finished(step, error)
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


def operations(calls: Collection[Call]) -> list[Call]:
    """The calls of the root steps, the operations."""
    return [call for call in calls if call.step.parent is None]


def describe(calls: Collection[Call]) -> list[tuple[str, str, StepKind, str]]:
    return [(call.observer, call.method, call.step.kind, call.step.name) for call in operations(calls)]


def draw_tree(calls: Sequence[Call]) -> list[str]:
    """The steps in the order of their start, indented by their depth, each with the type of its error.

    Each started step has to finish once, after its children.
    """
    errors: dict[Step, BaseException | None] = {}
    for call in calls:
        if call.method == "finished":
            assert call.step not in errors
            assert call.step.parent not in errors
            errors[call.step] = call.error
    lines: list[str] = []
    for call in calls:
        if call.method == "started":
            error = errors.pop(call.step)
            suffix = "" if error is None else f" !{type(error).__name__}"
            lines.append(f"{'  ' * depth(call.step)}{call.step.kind} {call.step.name}{suffix}")
    assert errors == {}
    return lines


def depth(step: Step) -> int:
    return 0 if step.parent is None else depth(step.parent) + 1


class UndeclaredEffect(InternalEffect[str]):
    pass


def authenticate() -> Effectful[User, QueryEffect]:
    return User(name="alice")
    yield  # pyright: ignore[reportUnreachable] - makes the guard a generator


def retry() -> MessageMiddlewareEffectful[object]:
    try:
        return (yield from Proceed())
    except ValueError:
        return (yield from Proceed())


def catch_all() -> MessageMiddlewareEffectful[object]:
    try:
        return (yield from Proceed())
    except Exception:  # noqa: BLE001 - checks that an error of the definitions does not reach the middleware
        return "caught"


def handle_as_user(user: User) -> StagedEffectful[str]:
    return f"{user.name} {(yield from TestInternalEffect())}"


def read_and_write() -> AtomicEffectful[str]:
    yield from TestExternalReadEffect()
    return write_transaction()


def write_without_transaction() -> StagedEffectful[str]:
    return (yield from TestDatabaseWriteEffect())


def publish_event() -> StagedEffectful[str, TestEvent]:
    yield from TestEvent()
    return "published"


@WriteTransaction
def publish_other_event_in_transaction() -> WriteTransactionEffectful[str, OtherEvent]:
    yield from OtherEvent()
    return (yield from TestDatabaseWriteEffect())


def publish_other_event_atomically() -> AtomicEffectful[str, OtherEvent]:
    yield from ()
    return publish_other_event_in_transaction()


def yield_undeclared_effect() -> StagedEffectful[str]:
    return (yield from UndeclaredEffect())


async def write_outbox() -> None:
    pass


def make_steps_environment(
    command_def: CommandDef[str],
    *,
    guard_defs: Collection[GuardDef[Any]] = (),
    middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] = (),
    effect_handler: Callable[..., Awaitable[str]] = return_result,
    database_write_handler: Callable[..., Awaitable[str]] = return_result,
    effect_middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] = (),
    dependency_defs: Collection[EffectDependencyDef[Any]] = (),
) -> EnvironmentImpl:
    """An environment of the command, with the event `test_event` of one handler and `other_event` of none."""
    return EnvironmentImpl(
        operation_engine=OperationEngineImpl(
            command_defs=[command_def],
            event_defs=[
                EventDef("test_event", TestEvent, handler_defs=[StagedEventHandlerDef("handler", handle_event)]),
                EventDef("other_event", OtherEvent),
            ],
            guard_defs=guard_defs,
            middleware_defs=middleware_defs,
        ),
        effect_defs=[
            EffectDef("test_internal", TestInternalEffect, effect_handler),
            EffectDef("test_external_read", TestExternalReadEffect, return_result),
            EffectDef("test_database_write", TestDatabaseWriteEffect, database_write_handler),
            EffectDef(WRITE_OUTBOX_EFFECT_NAME, WriteOutboxEffect, write_outbox),
        ],
        dependency_defs=dependency_defs,
        effect_middleware_defs=effect_middleware_defs,
    )


def make_retrying_environment() -> EnvironmentImpl:
    """The handler of the command needs a guard, its effect fails once, and the inner middleware retries it."""

    async def fail_once() -> str:
        attempts.append(None)
        if len(attempts) == 1:
            raise ValueError("effect_error")
        return "effect_result"

    attempts: MutableSequence[None] = []
    return make_steps_environment(
        StagedCommandDef("test_command", TestCommand, handle_as_user),
        guard_defs=[GuardDef("authenticate", authenticate)],
        middleware_defs=[MiddlewareDef("catch_all", catch_all), MiddlewareDef("retry", retry)],
        effect_handler=fail_once,
    )


async def handle_observed(environment: EnvironmentImpl, calls: MutableSequence[Call]) -> object:
    async with environment:
        with environment.observe(RecordingObserver(calls)):
            return await environment.handle(TestCommand())


class TestOperations:
    async def test_reports_start_and_finish_of_command_with_kind_name_and_message_id(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestCommand())

        assert describe(calls) == [
            ("observer", "started", StepKind.COMMAND_HANDLER, "test_command"),
            ("observer", "finished", StepKind.COMMAND_HANDLER, "test_command"),
        ]
        [started, finished] = operations(calls)
        assert started.step is finished.step
        assert finished.error is None

    async def test_reports_query(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestQuery())

        assert describe(calls) == [
            ("observer", "started", StepKind.QUERY_HANDLER, "test_query"),
            ("observer", "finished", StepKind.QUERY_HANDLER, "test_query"),
        ]

    async def test_reports_event_handler_named_by_event_and_handler_with_message_id_of_delivery(self) -> None:
        calls: MutableSequence[Call] = []
        message_id = str(uuid4())
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.deliver(TestEvent(), "handler", message_id)

        assert describe(calls) == [
            ("observer", "started", StepKind.EVENT_HANDLER, "test_event.handler"),
            ("observer", "finished", StepKind.EVENT_HANDLER, "test_event.handler"),
        ]
        assert operations(calls)[0].step.message_id == MessageId(message_id)

    async def test_passes_message_id_of_operation_to_each_step(self) -> None:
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

        assert len(calls) == 8
        assert {call.step.message_id for call in calls} == {message_ids[0]}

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

        first_operation = operations(calls)[0].step
        second_operation = operations(calls)[1].step
        assert first_operation.message_id == second_operation.message_id
        assert first_operation != second_operation
        assert [call.step for call in operations(calls) if call.method == "finished"].count(first_operation) == 1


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

        [_, finished] = operations(calls)
        assert finished.error is exc_info.value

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

        [_, finished] = operations(calls)
        assert finished.error is exc_info.value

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

        [_, finished] = operations(calls)
        assert finished.error is exc_info.value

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

        [_, finished] = operations(calls)
        assert finished.error is exc_info.value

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

        [_, finished] = operations(calls)
        assert isinstance(finished.error, CancelledError)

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


CALLER: ContextVar[str | None] = ContextVar("caller", default=None)


class ContextObserver(OperationObserver):
    """Records the value of `CALLER` that each step sees."""

    def __init__(self) -> None:
        self.callers: list[str | None] = []

    @override
    def step_started(self, step: Step) -> None:
        self.callers.append(CALLER.get())


class TestObservers:
    async def test_observer_sees_context_of_caller(self) -> None:
        observer = ContextObserver()
        environment = make_environment()

        async with environment:
            with environment.observe(observer):
                token = CALLER.set("dashboard")
                try:
                    await environment.handle(TestCommand())
                finally:
                    CALLER.reset(token)

        assert observer.callers
        assert set(observer.callers) == {"dashboard"}

    async def test_calls_observers_in_order_of_connection_on_start_and_finish(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with (
                environment.observe(RecordingObserver(calls, "first")),
                environment.observe(RecordingObserver(calls, "second")),
            ):
                await environment.handle(TestCommand())

        assert [(call.observer, call.method, call.step.kind) for call in calls] == [
            ("first", "started", StepKind.COMMAND_HANDLER),
            ("second", "started", StepKind.COMMAND_HANDLER),
            ("first", "started", StepKind.MESSAGE_HANDLER),
            ("second", "started", StepKind.MESSAGE_HANDLER),
            ("first", "started", StepKind.EFFECT),
            ("second", "started", StepKind.EFFECT),
            ("first", "started", StepKind.EFFECT_HANDLER),
            ("second", "started", StepKind.EFFECT_HANDLER),
            ("first", "finished", StepKind.EFFECT_HANDLER),
            ("second", "finished", StepKind.EFFECT_HANDLER),
            ("first", "finished", StepKind.EFFECT),
            ("second", "finished", StepKind.EFFECT),
            ("first", "finished", StepKind.MESSAGE_HANDLER),
            ("second", "finished", StepKind.MESSAGE_HANDLER),
            ("first", "finished", StepKind.COMMAND_HANDLER),
            ("second", "finished", StepKind.COMMAND_HANDLER),
        ]

    async def test_calls_observer_twice_when_it_is_connected_twice(self) -> None:
        calls: MutableSequence[Call] = []
        observer = RecordingObserver(calls)
        environment = make_environment()

        async with environment:
            with environment.observe(observer), environment.observe(observer):
                await environment.handle(TestCommand())

        assert [call.method for call in operations(calls)] == ["started", "started", "finished", "finished"]

    async def test_does_not_call_observer_after_exit_from_observe(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestCommand())
            await environment.handle(TestCommand())

        assert [call.method for call in operations(calls)] == ["started", "finished"]

    async def test_sees_operations_when_connected_before_start(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        with environment.observe(RecordingObserver(calls)):
            async with environment:
                await environment.handle(TestCommand())

        assert [call.method for call in operations(calls)] == ["started", "finished"]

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

        assert [call for call in calls if call.observer == "late"] == []
        assert [call.method for call in operations(calls)] == ["started", "finished"]

    async def test_reports_nothing_more_to_observer_disconnected_during_operation(self) -> None:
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

        assert [(call.method, call.step.kind) for call in calls] == [
            ("started", StepKind.COMMAND_HANDLER),
            ("started", StepKind.MESSAGE_HANDLER),
            ("started", StepKind.EFFECT),
            ("started", StepKind.EFFECT_HANDLER),
        ]


class TestObserverErrors:
    async def test_logs_error_of_observer_and_keeps_result_of_operation(self, caplog: pytest.LogCaptureFixture) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(FailingObserver(calls)):
                result = await environment.handle(TestCommand())

        assert result == "result"
        assert len(caplog.records) == len(calls)
        assert {(record.name, record.exc_info is not None) for record in caplog.records} == {
            ("fidem.core.environment", True),
        }

    async def test_reports_finish_and_calls_next_observer_after_error_of_observer(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with (
                environment.observe(FailingObserver(calls, "failing")),
                environment.observe(RecordingObserver(calls, "next")),
            ):
                await environment.handle(TestCommand())

        assert [(call.observer, call.method) for call in operations(calls)] == [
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


class TestSteps:
    async def test_reports_guard_middlewares_and_each_attempt_of_proceed_in_tree(self) -> None:
        calls: MutableSequence[Call] = []

        result = await handle_observed(make_retrying_environment(), calls)

        assert result == "alice effect_result"
        assert draw_tree(calls) == [
            "command_handler test_command",
            "  guard authenticate",
            "  message_middleware catch_all",
            "    message_middleware retry",
            "      message_handler test_command !ValueError",
            "        effect test_internal !ValueError",
            "          effect_handler test_internal !ValueError",
            "      message_handler test_command",
            "        effect test_internal",
            "          effect_handler test_internal",
        ]

    async def test_returns_same_result_without_observers(self) -> None:
        environment = make_retrying_environment()

        async with environment:
            result = await environment.handle(TestCommand())

        assert result == "alice effect_result"

    async def test_puts_reads_and_transaction_of_atomic_handler_into_step_of_handler(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(AtomicCommandDef("test_command", TestCommand, read_and_write))

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    effect test_external_read",
            "      effect_handler test_external_read",
            f"    transaction {write_transaction.name}",
            "      effect test_database_write",
            "        effect_handler test_database_write",
        ]

    async def test_reports_implicit_transaction_with_database_effect_inside(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(StagedCommandDef("test_command", TestCommand, write_without_transaction))

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    transaction fidem.core.transactions.implicit_write",
            "      effect test_database_write",
            "        effect_handler test_database_write",
        ]

    async def test_reports_event_published_by_handler_and_then_write_to_outbox(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(
            StagedCommandDef("test_command", TestCommand, publish_event, event_types=[TestEvent]),
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    event test_event",
            "    transaction fidem.core.transactions.implicit_write",
            f"      effect {WRITE_OUTBOX_EFFECT_NAME}",
            f"        effect_handler {WRITE_OUTBOX_EFFECT_NAME}",
        ]

    async def test_reports_event_without_handlers_published_in_transaction(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(
            AtomicCommandDef("test_command", TestCommand, publish_other_event_atomically, event_types=[OtherEvent]),
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            f"    transaction {publish_other_event_in_transaction.name}",
            "      event other_event",
            "      effect test_database_write",
            "        effect_handler test_database_write",
        ]

    async def test_reports_error_of_definitions_on_each_step_without_step_of_rejected_event(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(
            # The definition declares no events, so the event the handler publishes is rejected.
            StagedCommandDef("test_command", TestCommand, publish_event),
            middleware_defs=[MiddlewareDef("catch_all", catch_all)],
        )

        with pytest.raises(UnsupportedEventError):
            await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command !UnsupportedEventError",
            "  message_middleware catch_all !UnsupportedEventError",
            "    message_handler test_command !UnsupportedEventError",
        ]

    async def test_names_step_of_undeclared_effect_by_its_type(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(StagedCommandDef("test_command", TestCommand, yield_undeclared_effect))

        with pytest.raises(EffectNotDefinedError):
            await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command !EffectNotDefinedError",
            "  message_handler test_command !EffectNotDefinedError",
            "    effect tests.unit.environment.test_observer.UndeclaredEffect !EffectNotDefinedError",
        ]

    async def test_reports_query_and_handler_of_event(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_environment()

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                await environment.handle(TestQuery())
                await environment.deliver(TestEvent(), "handler", str(uuid4()))

        assert draw_tree(calls) == [
            "query_handler test_query",
            "  message_handler test_query",
            "event_handler test_event.handler",
            "  message_handler test_event.handler",
        ]

    async def test_finishes_each_open_step_with_cancelled_error_before_its_parent_and_closes_dependencies(
        self,
    ) -> None:
        async def handler(resource: Resource) -> str:
            handler_started.set()
            await Event().wait()
            return "effect_result"

        calls: MutableSequence[Call] = []
        handler_started = Event()
        environment = make_effect_steps_environment(effect_handler=handler)

        async with environment:
            with environment.observe(RecordingObserver(calls)):
                task = create_task(environment.handle(TestCommand()))
                await handler_started.wait()
                task.cancel()
                with pytest.raises(CancelledError):
                    await task

        assert draw_tree(calls) == [
            "command_handler test_command !CancelledError",
            "  message_handler test_command !CancelledError",
            "    effect test_internal !CancelledError",
            "      dependency_open resource",
            "      effect_handler test_internal !CancelledError",
            "      dependency_close resource",
        ]


class Connection:
    pass


@dataclass(frozen=True, slots=True)
class Repository:
    connection: Connection


async def open_resource() -> AsyncGenerator[Resource]:
    yield Resource()


async def open_connection() -> AsyncGenerator[Connection]:
    yield Connection()


async def open_repository(connection: Connection) -> AsyncGenerator[Repository]:
    yield Repository(connection)


async def use_resource(resource: Resource) -> str:
    return "effect_result"


async def use_repository(repository: Repository) -> str:
    return "effect_result"


async def use_connection(connection: Connection) -> str:
    return "effect_result"


async def log(effect_call: EffectCall, call_next: CallNext) -> object:
    return await call_next()


async def retry_effect(effect_call: EffectCall, call_next: CallNext) -> object:
    try:
        return await call_next()
    except ValueError:
        return await call_next()


@WriteTransaction
def write_twice() -> WriteTransactionEffectful[str]:
    yield from TestDatabaseWriteEffect()
    return (yield from TestDatabaseWriteEffect())


def write_twice_in_transaction() -> StagedEffectful[str]:
    return (yield from write_twice())


def make_effect_steps_environment(
    *,
    effect_handler: Callable[..., Awaitable[str]] = use_resource,
    dependency_defs: Collection[EffectDependencyDef[Any]] = (
        EffectDependencyDef("resource", open_resource, lifetime=EffectDependencyLifetime.EFFECT),
    ),
    effect_middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] = (),
) -> EnvironmentImpl:
    """The command yields one internal effect, by default its handler uses the dependency `resource` of the effect."""
    return make_steps_environment(
        StagedCommandDef("test_command", TestCommand, handle_internal_effect),
        effect_handler=effect_handler,
        dependency_defs=dependency_defs,
        effect_middleware_defs=effect_middleware_defs,
    )


class TestEffectSteps:
    async def test_reports_middlewares_and_each_attempt_with_its_dependencies_in_tree(self) -> None:
        async def fail_once(resource: Resource) -> str:
            attempts.append(resource)
            if len(attempts) == 1:
                raise ValueError("effect_error")
            return "effect_result"

        calls: MutableSequence[Call] = []
        attempts: MutableSequence[Resource] = []
        environment = make_effect_steps_environment(
            effect_handler=fail_once,
            effect_middleware_defs=[MiddlewareDef("log", log), MiddlewareDef("retry", retry_effect)],
        )

        result = await handle_observed(environment, calls)

        assert result == "effect_result"
        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    effect test_internal",
            "      effect_middleware log",
            "        effect_middleware retry",
            "          dependency_open resource",
            "          effect_handler test_internal !ValueError",
            "          dependency_close resource",
            "          dependency_open resource",
            "          effect_handler test_internal",
            "          dependency_close resource",
        ]

    async def test_opens_dependencies_one_after_another_and_closes_them_in_reverse_order(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_effect_steps_environment(
            effect_handler=use_repository,
            dependency_defs=[
                EffectDependencyDef("connection", open_connection, lifetime=EffectDependencyLifetime.EFFECT),
                EffectDependencyDef("repository", open_repository, lifetime=EffectDependencyLifetime.EFFECT),
            ],
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    effect test_internal",
            "      dependency_open connection",
            "      dependency_open repository",
            "      effect_handler test_internal",
            "      dependency_close repository",
            "      dependency_close connection",
        ]

    async def test_opens_dependency_of_transaction_in_first_effect_and_closes_it_at_end_of_transaction(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(
            StagedCommandDef("test_command", TestCommand, write_twice_in_transaction),
            database_write_handler=use_connection,
            dependency_defs=[
                EffectDependencyDef("connection", open_connection, lifetime=EffectDependencyLifetime.TRANSACTION),
            ],
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            f"    transaction {write_twice.name}",
            "      effect test_database_write",
            "        dependency_open connection",
            "        effect_handler test_database_write",
            "      effect test_database_write",
            "        effect_handler test_database_write",
            "      dependency_close connection",
        ]

    async def test_closes_dependency_of_implicit_transaction_at_its_end(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_steps_environment(
            StagedCommandDef("test_command", TestCommand, write_without_transaction),
            database_write_handler=use_connection,
            dependency_defs=[
                EffectDependencyDef("connection", open_connection, lifetime=EffectDependencyLifetime.TRANSACTION),
            ],
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    transaction fidem.core.transactions.implicit_write",
            "      effect test_database_write",
            "        dependency_open connection",
            "        effect_handler test_database_write",
            "      dependency_close connection",
        ]

    async def test_closes_dependency_of_message_at_end_of_operation(self) -> None:
        calls: MutableSequence[Call] = []
        environment = make_effect_steps_environment(
            dependency_defs=[
                EffectDependencyDef("resource", open_resource, lifetime=EffectDependencyLifetime.MESSAGE),
            ],
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    effect test_internal",
            "      dependency_open resource",
            "      effect_handler test_internal",
            "  dependency_close resource",
        ]

    async def test_reports_one_opening_of_dependency_shared_by_concurrent_calls(self) -> None:
        async def call_twice(effect_call: EffectCall, call_next: CallNext) -> object:
            first, _ = await gather(call_next(), call_next())
            return first

        async def open_resource_slowly() -> AsyncGenerator[Resource]:
            # Lets the second call reach the dependency while the first one opens it.
            await sleep(0)
            yield Resource()

        calls: MutableSequence[Call] = []
        environment = make_effect_steps_environment(
            dependency_defs=[
                EffectDependencyDef("resource", open_resource_slowly, lifetime=EffectDependencyLifetime.MESSAGE),
            ],
            effect_middleware_defs=[MiddlewareDef("call_twice", call_twice)],
        )

        await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command",
            "  message_handler test_command",
            "    effect test_internal",
            "      effect_middleware call_twice",
            "        dependency_open resource",
            "        effect_handler test_internal",
            "        effect_handler test_internal",
            "  dependency_close resource",
        ]

    async def test_closes_opened_dependencies_without_step_of_handler_when_opening_fails(self) -> None:
        async def fail_to_open(connection: Connection) -> AsyncGenerator[Repository]:
            raise ValueError("open_error")
            yield Repository(connection)  # pyright: ignore[reportUnreachable] - makes the factory a generator

        calls: MutableSequence[Call] = []
        environment = make_effect_steps_environment(
            effect_handler=use_repository,
            dependency_defs=[
                EffectDependencyDef("connection", open_connection, lifetime=EffectDependencyLifetime.EFFECT),
                EffectDependencyDef("repository", fail_to_open, lifetime=EffectDependencyLifetime.EFFECT),
            ],
        )

        with pytest.raises(ValueError, match="open_error"):
            await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command !ValueError",
            "  message_handler test_command !ValueError",
            "    effect test_internal !ValueError",
            "      dependency_open connection",
            "      dependency_open repository !ValueError",
            "      dependency_close connection",
        ]

    async def test_finishes_closing_with_its_own_error(self) -> None:
        async def fail_to_close() -> AsyncGenerator[Resource]:
            yield Resource()
            raise ValueError("close_error")

        calls: MutableSequence[Call] = []
        environment = make_effect_steps_environment(
            dependency_defs=[EffectDependencyDef("resource", fail_to_close, lifetime=EffectDependencyLifetime.EFFECT)],
        )

        with pytest.raises(ValueError, match="close_error"):
            await handle_observed(environment, calls)

        assert draw_tree(calls) == [
            "command_handler test_command !ValueError",
            "  message_handler test_command !ValueError",
            "    effect test_internal !ValueError",
            "      dependency_open resource",
            "      effect_handler test_internal",
            "      dependency_close resource !ValueError",
        ]
