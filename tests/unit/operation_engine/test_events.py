from collections.abc import Callable, MutableSequence, Sequence
from typing import Any

import pytest

from fidem.core._ids import delivery_message_id
from fidem.core.di.core import DependencyNotFoundError, UnsupportedFunctionError
from fidem.core.effects import Effect, Effectful
from fidem.core.guards import GuardDef
from fidem.core.messages import (
    AtomicEffectful,
    Event,
    MessageId,
    QueryEffect,
    QueryEffectful,
    StagedEffectful,
    StagedHandler,
)
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.definitions import (
    AtomicCommandDef,
    AtomicEventHandlerDef,
    EventDef,
    ExecutionMode,
    MessageMiddleware,
    MessageMiddlewareEffectful,
    Proceed,
    StagedCommandDef,
    StagedEventHandlerDef,
)
from fidem.core.operation_engine.engine import OperationEngineImpl
from fidem.core.operation_engine.errors import (
    DuplicateEventDefError,
    DuplicateEventHandlerDefError,
    EventHandlerNotDefinedError,
    EventNotDefinedError,
    MessageNotDefinedError,
    UnsupportedEventError,
)
from fidem.core.operation_engine.instructions import (
    CallEffectHandlerInstruction,
    ExecutionPlan,
    RunTransactionInstruction,
)
from fidem.core.outbox import OutboxEvent, WriteOutboxEffect
from fidem.core.transactions import (
    IMPLICIT_WRITE_TRANSACTION,
    ReadTransaction,
    ReadTransactionEffectful,
    WriteTransaction,
    WriteTransactionEffect,
    WriteTransactionEffectful,
)
from tests.effects import TestDatabaseWriteEffect, TestInternalEffect
from tests.messages import OtherEvent, TestCommand, TestEvent, TestQuery
from tests.unit.operation_engine.helpers import (
    MESSAGE_ID,
    OtherService,
    Service,
    collect_effect_ids,
    collect_effects,
    handle_without_effects,
    make_engine,
    make_query_engine,
    run_plan,
)


class UndefinedEvent(Event):
    pass


def handle_event() -> StagedEffectful[None]:
    yield from ()


@WriteTransaction
def save_nothing() -> WriteTransactionEffectful[None]:
    yield from ()


def handle_event_atomically() -> AtomicEffectful[None]:
    yield from ()
    return save_nothing()


EVENT_DEFS: Sequence[EventDef[Any]] = [
    EventDef(
        name="test.event",
        event_type=TestEvent,
        version=2,
        handler_defs=[
            StagedEventHandlerDef("first", handle_event),
            AtomicEventHandlerDef("second", handle_event_atomically),
        ],
    ),
    EventDef(name="test.other", event_type=OtherEvent),
]


@WriteTransaction
def publish_in_transaction(event: Event) -> WriteTransactionEffectful[str, Event]:
    yield from event
    return (yield from TestDatabaseWriteEffect())


def publish_other_event() -> StagedEffectful[None, OtherEvent]:
    yield from OtherEvent()


def publish_other_event_atomically() -> AtomicEffectful[str, Event]:
    yield from ()
    return publish_in_transaction(OtherEvent())


def publish_event_in_transaction() -> StagedEffectful[str, Event]:
    return (yield from publish_in_transaction(TestEvent()))


def publish_event_atomically() -> AtomicEffectful[str, Event]:
    yield from ()
    return publish_in_transaction(TestEvent())


def publish_undefined_event() -> StagedEffectful[str, Event]:
    try:
        yield from UndefinedEvent()
    except Exception:  # noqa: BLE001 - checks that no error reaches the handler
        return "swallowed"
    return "unreachable"


@WriteTransaction
def publish_undefined_event_in_transaction() -> WriteTransactionEffectful[str, Event]:
    try:
        return (yield from publish_in_transaction.function(UndefinedEvent()))
    except Exception:  # noqa: BLE001 - checks that no error reaches the transaction
        return "swallowed"


def publish_undefined_event_atomically() -> AtomicEffectful[str, Event]:
    yield from ()
    return publish_undefined_event_in_transaction()


def make_publishing_engine(
    handler: StagedHandler[Any, Any] = handle_without_effects,
    guard_defs: Sequence[GuardDef[Any]] = (),
    middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] = (),
    command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]] = StagedCommandDef,
) -> OperationEngineImpl:
    """Makes the engine of a handler that may publish any event, so that only the place of an event forbids it."""
    return make_engine(
        handler=handler,
        guard_defs=guard_defs,
        middleware_defs=middleware_defs,
        command_def_type=command_def_type,
        event_defs=EVENT_DEFS,
        event_types=[Event],
    )


def plan_publishing(event: Event) -> ExecutionPlan[Any]:
    def handler() -> StagedEffectful[None, Event]:
        yield from event

    return make_publishing_engine(handler).handle(TestCommand(), MESSAGE_ID)


def publish_event_hidden_from_type_checker() -> StagedEffectful[None, OtherEvent]:
    # `Any` hides the event from the type checker, the engine still checks it.
    event: Any = TestEvent()
    yield from event


def plan_yielding_in_middleware(yielded: Event | WriteTransactionEffect[str, Event]) -> ExecutionPlan[Any]:
    def middleware() -> MessageMiddlewareEffectful[object]:
        yield from yielded  # pyright: ignore[reportReturnType] - checks what the middleware type forbids
        return (yield from Proceed())

    return make_publishing_engine(middleware_defs=[MiddlewareDef("test", middleware)]).handle(
        TestCommand(),
        MESSAGE_ID,
    )


def plan_publishing_in_transaction_of_middleware(event: Event) -> ExecutionPlan[Any]:
    return plan_yielding_in_middleware(publish_in_transaction(event))


def plan_publishing_in_guard(event: Event) -> ExecutionPlan[Any]:
    def service() -> Effectful[Service, QueryEffect]:
        yield from event  # pyright: ignore[reportReturnType] - checks what the guard type forbids
        return Service()

    def handler(service: Service) -> StagedEffectful[None, Event]:
        yield from ()

    return make_publishing_engine(handler, guard_defs=[GuardDef("service", service)]).handle(TestCommand(), MESSAGE_ID)


def plan_publishing_in_reads_of_atomic_handler(event: Event) -> ExecutionPlan[Any]:
    def handler() -> AtomicEffectful[None, Event]:
        yield from event  # pyright: ignore[reportReturnType] - checks what the reads of an atomic handler forbid
        return save_nothing()

    return make_publishing_engine(handler, command_def_type=AtomicCommandDef).handle(TestCommand(), MESSAGE_ID)


def plan_publishing_in_read_transaction(event: Event) -> ExecutionPlan[Any]:
    @ReadTransaction
    def transaction() -> ReadTransactionEffectful[None]:
        yield from event  # pyright: ignore[reportReturnType] - checks what the read transaction type forbids

    def handler() -> StagedEffectful[None, Event]:
        yield from transaction()

    return make_publishing_engine(handler).handle(TestCommand(), MESSAGE_ID)


def plan_publishing_in_query(event: Event) -> ExecutionPlan[Any]:
    def handler() -> QueryEffectful[None]:
        yield from event  # pyright: ignore[reportReturnType] - checks what the query type forbids

    return make_query_engine(handler).handle(TestQuery(), MESSAGE_ID)


def retry_once() -> MessageMiddlewareEffectful[object]:
    try:
        return (yield from Proceed())
    except ValueError:
        return (yield from Proceed())


class TestEvents:
    def test_writes_events_of_atomic_transaction_to_outbox_at_end_of_transaction(self) -> None:
        def handler() -> AtomicEffectful[str, Event]:
            yield from ()
            return publish_in_transaction(event)

        event = TestEvent()
        engine = make_publishing_engine(handler, command_def_type=AtomicCommandDef)
        execution_plan = engine.handle(TestCommand(), MESSAGE_ID)

        instruction = execution_plan.send(None)
        assert isinstance(instruction, RunTransactionInstruction)
        write_instruction = instruction.plan.send(None)
        assert isinstance(write_instruction, CallEffectHandlerInstruction)
        assert isinstance(write_instruction.call.effect, TestDatabaseWriteEffect)
        outbox_instruction = instruction.plan.send("write_result")
        assert isinstance(outbox_instruction, CallEffectHandlerInstruction)
        assert isinstance(outbox_instruction.call.effect, WriteOutboxEffect)
        assert [outbox_event.event for outbox_event in outbox_instruction.call.effect.events] == [event]
        with pytest.raises(StopIteration) as exc_info:
            instruction.plan.send(None)
        assert exc_info.value.value == "write_result"

    def test_makes_outbox_event_with_its_definition_and_handlers(self) -> None:
        event = TestEvent()

        effects = collect_effects(plan_publishing(event))

        assert len(effects) == 1
        assert isinstance(effects[0].call.effect, WriteOutboxEffect)
        outbox_event = effects[0].call.effect.events[0]
        assert effects[0].call.effect.events == (
            OutboxEvent(
                event_id=outbox_event.event_id,
                source_message_id=MESSAGE_ID,
                name="test.event",
                version=2,
                handlers=("first", "second"),
                event=event,
            ),
        )
        assert outbox_event.handler_message_id("first") == delivery_message_id(outbox_event.event_id, "first")

    def test_takes_event_id_from_effect_ids_in_place_of_event(self) -> None:
        def handler() -> StagedEffectful[None, TestEvent]:
            yield from TestInternalEffect()
            yield from TestEvent()
            yield from TestInternalEffect()

        def plain_handler() -> Effectful[None, Effect[Any]]:
            yield from TestInternalEffect()
            yield from TestInternalEffect()
            yield from TestInternalEffect()

        effects = collect_effects(make_publishing_engine(handler).handle(TestCommand(), MESSAGE_ID))
        plain_effect_ids = collect_effect_ids(make_engine(plain_handler).handle(TestCommand(), MESSAGE_ID))

        outbox_effect = effects[2].call.effect
        assert isinstance(outbox_effect, WriteOutboxEffect)
        assert [effects[0].call.effect_id, outbox_effect.events[0].event_id] == plain_effect_ids[:2]
        assert effects[1].call.effect_id == plain_effect_ids[2]

    def test_generates_same_event_ids_for_same_message_id(self) -> None:
        first = collect_effects(plan_publishing(TestEvent()))
        second = collect_effects(plan_publishing(TestEvent()))

        assert [effect.call.effect_id for effect in first] == [effect.call.effect_id for effect in second]
        assert isinstance(first[0].call.effect, WriteOutboxEffect)
        assert isinstance(second[0].call.effect, WriteOutboxEffect)
        assert first[0].call.effect.events[0].event_id == second[0].call.effect.events[0].event_id

    def test_writes_events_of_transaction_in_one_effect_and_skips_events_without_handlers(self) -> None:
        @WriteTransaction
        def transaction() -> WriteTransactionEffectful[None, Event]:
            yield from first
            yield from OtherEvent()
            yield from second

        def handler() -> AtomicEffectful[None, Event]:
            yield from ()
            return transaction()

        first = TestEvent()
        second = TestEvent()
        engine = make_publishing_engine(handler, command_def_type=AtomicCommandDef)

        effects = collect_effects(engine.handle(TestCommand(), MESSAGE_ID))

        assert len(effects) == 1
        assert isinstance(effects[0].call.effect, WriteOutboxEffect)
        assert [outbox_event.event for outbox_event in effects[0].call.effect.events] == [first, second]

    @pytest.mark.parametrize(
        argnames=("command_def_type", "handler"),
        argvalues=[(StagedCommandDef, publish_other_event), (AtomicCommandDef, publish_other_event_atomically)],
    )
    def test_does_not_write_outbox_when_no_event_has_handlers(
        self,
        command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]],
        handler: StagedHandler[Any, Any],
    ) -> None:
        engine = make_publishing_engine(handler, command_def_type=command_def_type)

        effects = collect_effects(engine.handle(TestCommand(), MESSAGE_ID))

        assert not any(isinstance(effect.call.effect, WriteOutboxEffect) for effect in effects)

    def test_writes_events_of_staged_handler_after_it_returns_outside_its_transactions(self) -> None:
        def handler() -> StagedEffectful[str, Event]:
            transaction_result = yield from publish_in_transaction(first)
            published = yield from second
            return f"{transaction_result} {published}"

        first = TestEvent()
        second = TestEvent()
        execution_plan = make_publishing_engine(handler).handle(TestCommand(), MESSAGE_ID)

        instruction = execution_plan.send(None)
        assert isinstance(instruction, RunTransactionInstruction)
        write_instruction = instruction.plan.send(None)
        assert isinstance(write_instruction, CallEffectHandlerInstruction)
        assert isinstance(write_instruction.call.effect, TestDatabaseWriteEffect)
        with pytest.raises(StopIteration):
            instruction.plan.send("write_result")
        outbox_transaction_instruction = execution_plan.send("write_result")
        assert isinstance(outbox_transaction_instruction, RunTransactionInstruction)
        assert outbox_transaction_instruction.transaction is IMPLICIT_WRITE_TRANSACTION
        outbox_instruction = outbox_transaction_instruction.plan.send(None)
        assert isinstance(outbox_instruction, CallEffectHandlerInstruction)
        assert isinstance(outbox_instruction.call.effect, WriteOutboxEffect)
        assert [outbox_event.event for outbox_event in outbox_instruction.call.effect.events] == [first, second]
        with pytest.raises(StopIteration):
            outbox_transaction_instruction.plan.send(None)
        with pytest.raises(StopIteration) as exc_info:
            execution_plan.send(None)
        assert exc_info.value.value == "write_result None"

    def test_drops_events_of_failed_run_of_staged_handler(self) -> None:
        def handler() -> StagedEffectful[None, TestEvent]:
            nonlocal runs
            runs += 1
            yield from failed_event if runs == 1 else event
            if runs == 1:
                raise ValueError("handler_error")

        runs = 0
        failed_event = TestEvent()
        event = TestEvent()
        engine = make_publishing_engine(
            handler=handler,
            middleware_defs=[MiddlewareDef("retry", retry_once)],
        )

        effects = collect_effects(engine.handle(TestCommand(), MESSAGE_ID))

        assert len(effects) == 1
        assert isinstance(effects[0].call.effect, WriteOutboxEffect)
        assert [outbox_event.event for outbox_event in effects[0].call.effect.events] == [event]

    @pytest.mark.parametrize(
        argnames=("command_def_type", "handler"),
        argvalues=[(StagedCommandDef, publish_event_in_transaction), (AtomicCommandDef, publish_event_atomically)],
    )
    def test_throws_outbox_error_into_middleware_so_that_it_can_retry(
        self,
        command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]],
        handler: StagedHandler[Any, Any],
    ) -> None:
        def write_outbox_once(instruction: CallEffectHandlerInstruction[Any]) -> object:
            if isinstance(instruction.call.effect, WriteOutboxEffect):
                outbox_effects.append(instruction.call.effect)
                if len(outbox_effects) == 1:
                    raise ValueError("outbox_error")
            return "effect_result"

        outbox_effects: MutableSequence[WriteOutboxEffect] = []
        engine = make_publishing_engine(
            handler=handler,
            middleware_defs=[MiddlewareDef("retry", retry_once)],
            command_def_type=command_def_type,
        )

        result = run_plan(engine.handle(TestCommand(), MESSAGE_ID), write_outbox_once)

        assert result == "effect_result"
        assert len(outbox_effects) == 2
        assert outbox_effects[0].events[0].event_id == outbox_effects[1].events[0].event_id

    @pytest.mark.parametrize(
        argnames=("command_def_type", "handler"),
        argvalues=[(StagedCommandDef, publish_undefined_event), (AtomicCommandDef, publish_undefined_event_atomically)],
    )
    def test_raises_event_not_defined_error_without_throwing_it_into_handler(
        self,
        command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]],
        handler: StagedHandler[Any, Any],
    ) -> None:
        engine = make_publishing_engine(handler, command_def_type=command_def_type)

        with pytest.raises(EventNotDefinedError) as exc_info:
            run_plan(engine.handle(TestCommand(), MESSAGE_ID))

        assert exc_info.value.args == (UndefinedEvent,)

    @pytest.mark.parametrize(
        argnames=("command_def_type", "handler"),
        argvalues=[
            (StagedCommandDef, publish_undefined_event),
            (AtomicCommandDef, publish_undefined_event_atomically),
            (StagedCommandDef, publish_event_hidden_from_type_checker),
        ],
    )
    def test_raises_unsupported_event_error_without_throwing_it_into_handler_when_event_is_not_declared(
        self,
        command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]],
        handler: StagedHandler[Any, Any],
    ) -> None:
        engine = make_engine(
            handler, command_def_type=command_def_type, event_defs=EVENT_DEFS, event_types=[OtherEvent]
        )

        with pytest.raises(UnsupportedEventError) as exc_info:
            run_plan(engine.handle(TestCommand(), MESSAGE_ID))

        event, allowed = exc_info.value.args
        assert isinstance(event, UndefinedEvent | TestEvent)
        assert allowed == (OtherEvent,)

    @pytest.mark.parametrize(
        "plan",
        [
            plan_yielding_in_middleware,
            plan_publishing_in_transaction_of_middleware,
            plan_publishing_in_guard,
            plan_publishing_in_reads_of_atomic_handler,
            plan_publishing_in_read_transaction,
            plan_publishing_in_query,
        ],
    )
    def test_raises_unsupported_event_error_where_no_event_is_allowed(
        self,
        plan: Callable[[Event], ExecutionPlan[Any]],
    ) -> None:
        event = TestEvent()

        with pytest.raises(UnsupportedEventError) as exc_info:
            run_plan(plan(event))

        assert exc_info.value.args == (event, ())

    def test_allows_event_of_subclass_of_declared_event_type(self) -> None:
        def handler() -> StagedEffectful[None, Event]:
            yield from event

        event = TestEvent()
        engine = make_publishing_engine(handler)

        effects = collect_effects(engine.handle(TestCommand(), MESSAGE_ID))

        assert isinstance(effects[0].call.effect, WriteOutboxEffect)
        assert [outbox_event.event for outbox_event in effects[0].call.effect.events] == [event]

    @pytest.mark.parametrize("event_types", [[UndefinedEvent], [TestEvent, UndefinedEvent]])
    def test_raises_event_not_defined_error_on_start_when_handler_declares_undefined_event(
        self,
        event_types: Sequence[type[Event]],
    ) -> None:
        with pytest.raises(EventNotDefinedError) as exc_info:
            make_engine(handle_without_effects, event_defs=EVENT_DEFS, event_types=event_types)

        assert exc_info.value.args == (UndefinedEvent,)


class TestDeliver:
    def test_exposes_event_defs(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)

        assert engine.event_defs == tuple(EVENT_DEFS)

    def test_runs_named_staged_handler_with_event_and_message_id(self) -> None:
        def handler(event: TestEvent, message_id: MessageId) -> StagedEffectful[None]:
            calls.append((event, message_id))
            yield from effect

        calls: MutableSequence[tuple[TestEvent, MessageId]] = []
        event = TestEvent()
        effect = TestInternalEffect()
        engine = OperationEngineImpl(
            event_defs=[
                EventDef(
                    name="test",
                    event_type=TestEvent,
                    handler_defs=[StagedEventHandlerDef("other", handle_event), StagedEventHandlerDef("test", handler)],
                ),
            ],
        )

        effects = collect_effects(engine.deliver(event, "test", MESSAGE_ID))

        assert calls == [(event, MESSAGE_ID)]
        assert [instruction.call.effect for instruction in effects] == [effect]
        assert effects[0].call.message is event

    def test_runs_atomic_handler_in_its_write_transaction(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)
        transactions: MutableSequence[object] = []

        run_plan(engine.deliver(TestEvent(), "second", MESSAGE_ID), on_transaction=transactions.append)

        assert transactions == [save_nothing]

    def test_writes_events_of_handler_with_message_id_of_delivery_as_source(self) -> None:
        def handler() -> StagedEffectful[None, OtherEvent]:
            yield from OtherEvent()

        engine = OperationEngineImpl(
            event_defs=[
                EventDef(
                    name="test",
                    event_type=TestEvent,
                    handler_defs=[StagedEventHandlerDef("test", handler, event_types=[OtherEvent])],
                ),
                EventDef("other", OtherEvent, handler_defs=[StagedEventHandlerDef("other", handle_event)]),
            ],
        )

        effects = collect_effects(engine.deliver(TestEvent(), "test", MESSAGE_ID))

        assert isinstance(effects[0].call.effect, WriteOutboxEffect)
        assert [outbox_event.source_message_id for outbox_event in effects[0].call.effect.events] == [MESSAGE_ID]

    def test_raises_value_error_when_message_id_of_delivery_is_not_uuid(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)

        with pytest.raises(ValueError, match="not a UUID"):
            run_plan(engine.deliver(TestEvent(), "first", MessageId("event:first")))

    def test_raises_event_not_defined_error_when_delivers_undefined_event(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)

        with pytest.raises(EventNotDefinedError) as exc_info:
            run_plan(engine.deliver(UndefinedEvent(), "first", MESSAGE_ID))

        assert exc_info.value.args == (UndefinedEvent,)

    def test_raises_event_handler_not_defined_error_when_handler_is_not_declared(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)

        with pytest.raises(EventHandlerNotDefinedError) as exc_info:
            run_plan(engine.deliver(TestEvent(), "unknown", MESSAGE_ID))

        assert exc_info.value.args == (TestEvent, "unknown")

    def test_raises_not_implemented_error_when_handler_is_durable(self) -> None:
        handler_def = StagedEventHandlerDef("test", handle_event, execution_mode=ExecutionMode.DURABLE)
        engine = OperationEngineImpl(event_defs=[EventDef("test", TestEvent, handler_defs=[handler_def])])

        with pytest.raises(NotImplementedError):
            run_plan(engine.deliver(TestEvent(), "test", MESSAGE_ID))


class TestHandleEvent:
    def test_raises_message_not_defined_error_when_handles_event(self) -> None:
        engine = make_engine(handle_without_effects, event_defs=EVENT_DEFS)

        with pytest.raises(MessageNotDefinedError) as exc_info:
            engine.handle(TestEvent(), MESSAGE_ID).send(None)  # pyright: ignore[reportArgumentType] - checks what the type forbids

        assert exc_info.value.args == (TestEvent,)


class TestEventDefinition:
    @pytest.mark.parametrize("same", ["type", "name"])
    def test_raises_duplicate_event_def_error_when_events_have_same_type_or_name(self, same: str) -> None:
        event_defs = [
            EventDef("first", TestEvent),
            EventDef("first" if same == "name" else "second", OtherEvent if same == "name" else TestEvent),
        ]

        with pytest.raises(DuplicateEventDefError) as exc_info:
            OperationEngineImpl(event_defs=event_defs)

        assert exc_info.value.args == (event_defs,)

    def test_raises_duplicate_event_handler_def_error_when_handlers_of_event_have_same_name(self) -> None:
        handler_defs = [StagedEventHandlerDef("test", handle_event), StagedEventHandlerDef("test", handle_event)]

        with pytest.raises(DuplicateEventHandlerDefError) as exc_info:
            OperationEngineImpl(event_defs=[EventDef("test", TestEvent, handler_defs=handler_defs)])

        assert exc_info.value.args == (handler_defs,)

    def test_allows_same_handler_name_in_different_events(self) -> None:
        OperationEngineImpl(
            event_defs=[
                EventDef("test", TestEvent, handler_defs=[StagedEventHandlerDef("handler", handle_event)]),
                EventDef("other", OtherEvent, handler_defs=[StagedEventHandlerDef("handler", handle_event)]),
            ]
        )

    def test_raises_unsupported_function_error_when_event_handler_is_not_generator_function(self) -> None:
        def handler(event: TestEvent) -> None:
            return None

        with pytest.raises(UnsupportedFunctionError) as exc_info:
            OperationEngineImpl(
                event_defs=[
                    EventDef("test", TestEvent, handler_defs=[StagedEventHandlerDef("test", handler)]),  # pyright: ignore[reportArgumentType] - checks a wrong handler
                ]
            )

        assert exc_info.value.args == (handler,)

    def test_binds_parameters_of_event_handler_and_its_middlewares_to_guards_of_event(self) -> None:
        def service(event: TestEvent) -> Effectful[Service, QueryEffect]:
            yield from ()
            return Service()

        def middleware(other: OtherService) -> MessageMiddlewareEffectful[object]:
            return (yield from Proceed())

        def handler(event: TestEvent, service: Service) -> StagedEffectful[None]:
            yield from ()

        with pytest.raises(DependencyNotFoundError) as exc_info:
            OperationEngineImpl(
                event_defs=[
                    EventDef(
                        name="test",
                        event_type=TestEvent,
                        handler_defs=[
                            StagedEventHandlerDef("ok", handler),
                            StagedEventHandlerDef("test", handler, [MiddlewareDef("test", middleware)]),
                        ],
                    ),
                ],
                guard_defs=[GuardDef("service", service)],
            )

        assert exc_info.value.args == (middleware, "other", OtherService)
