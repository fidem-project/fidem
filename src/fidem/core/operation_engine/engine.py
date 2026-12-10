from collections.abc import Callable, Collection, Iterable, Mapping, MutableSequence, Sequence
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, Final, Self
from uuid import UUID

from fidem.core._ids import HANDLER_STREAM, EffectIdStream, guard_stream, middleware_stream, parse_message_id
from fidem.core._validation import check_unique
from fidem.core.di.core import BoundFunction, DependencyKey, make_message_dependencies
from fidem.core.effects import (
    DatabaseEffect,
    DatabaseReadEffect,
    DatabaseWriteEffect,
    Effect,
    Effectful,
    EffectId,
    ExternalEffect,
    ExternalWriteEffect,
    InternalEffect,
)
from fidem.core.errors import DefinitionError
from fidem.core.guards import GuardContainer, GuardDef, GuardInputDef, GuardResolutionStep, GuardValues
from fidem.core.messages import (
    QUERY_EFFECT_TYPES,
    Command,
    Event,
    EventHandlerName,
    Message,
    MessageId,
    MessageName,
    Query,
)
from fidem.core.middlewares import MiddlewareDef, check_middleware_defs, select_middleware_defs
from fidem.core.operation_engine.definitions import (
    AnyEventHandlerDef,
    AtomicCommandDef,
    AtomicEventHandlerDef,
    CommandDef,
    EventDef,
    EventHandlerDef,
    ExecutionMode,
    MessageDef,
    MessageMiddleware,
    Proceed,
    QueryDef,
    StagedCommandDef,
    StagedEventHandlerDef,
)
from fidem.core.operation_engine.errors import (
    DuplicateEventDefError,
    DuplicateEventHandlerDefError,
    DuplicateMessageDefError,
    EventHandlerNotDefinedError,
    EventNotDefinedError,
    MessageNotDefinedError,
    UnsupportedAtomicResultError,
    UnsupportedEffectError,
    UnsupportedEventError,
)
from fidem.core.operation_engine.instructions import (
    CallEffectHandlerInstruction,
    EffectCall,
    ExecutionPlan,
    Instruction,
    OperationEngine,
    RunStepInstruction,
    RunTransactionInstruction,
    StepKind,
)
from fidem.core.operation_engine.model import (
    EventModel,
    HandlerModel,
    MiddlewareModel,
    OperationEngineModel,
    event_handler_operation_name,
)
from fidem.core.outbox import OutboxEvent, WriteOutboxEffect
from fidem.core.transactions import (
    IMPLICIT_READ_TRANSACTION,
    IMPLICIT_WRITE_TRANSACTION,
    AnyTransaction,
    ReadTransactionEffect,
    WriteTransactionEffect,
)

__all__ = [
    "OperationEngineImpl",
]


@dataclass(frozen=True, slots=True)
class _PreparedGuard:
    step: GuardResolutionStep
    stream: str
    """Names the stream of the ids of the guard effects."""

    @property
    def name(self) -> str:
        return self.step.provider.key.name


type _AnyMessageDef = MessageDef[Any] | AnyEventHandlerDef


@dataclass(frozen=True, slots=True)
class _PreparedMessage[MessageDefT: _AnyMessageDef]:
    message_def: MessageDefT
    operation_name: str
    """Names the step of the handler, like the operation: `transfer`, `order_paid.notify`."""
    guards: Sequence[_PreparedGuard]
    """Guards of the middlewares and the handler, each one after its guards."""
    middlewares: Sequence[MiddlewareModel]
    """Middlewares from the outer one."""
    handler: BoundFunction
    input_keys: Collection[DependencyKey]
    """Inputs the guards need."""


@dataclass(frozen=True, slots=True)
class _PreparedEvent:
    event_def: EventDef[Any]
    handlers: Mapping[EventHandlerName, _PreparedMessage[AnyEventHandlerDef]]


@dataclass(frozen=True, slots=True)
class _Execution:
    """One run of a message."""

    message: Message[Any]
    message_id: MessageId
    values: GuardValues
    message_uuid: UUID
    declared_events: Mapping[type[Message[Any]], _PreparedEvent]

    def effect_ids(self, stream: str) -> EffectIdStream:
        """The ids of the effects of the stream of this run."""
        return EffectIdStream(self.message_uuid, stream)


type _EventBuffer = MutableSequence[OutboxEvent]
"""Events published so far by a transaction or a staged handler."""


@dataclass(frozen=True, slots=True)
class _Publication:
    """Events allowed in a run and where the published ones go."""

    event_types: tuple[type[Event], ...]
    events: _EventBuffer


_NO_PUBLICATION: Final = _Publication(event_types=(), events=[])
"""Allows no events, so its buffer stays empty and may be shared."""

_HANDLED_EFFECT_TYPES: Final = (InternalEffect, ExternalEffect, DatabaseEffect)
_ANY_EFFECT_TYPES: Final[tuple[type[Effect[Any]], ...]] = (Effect,)


@dataclass(frozen=True, slots=True)
class _EffectPlanner:
    """Turns each effect of an effectful into the instructions that run it."""

    execution: _Execution
    allowed_effect_types: tuple[type[Effect[Any]], ...]
    generate_effect_id: Callable[[], EffectId]
    publication: _Publication = _NO_PUBLICATION
    """`_run_writing_events` gives each run that may publish its own buffer."""
    in_transaction: bool = False
    proceed: Callable[[], ExecutionPlan[Any]] | None = None
    """Runs the inner part of the middleware chain, `None` outside a middleware."""

    def plan(self, effect: Effect[Any] | Event) -> Iterable[Instruction[Any]]:
        if isinstance(effect, Event):
            # A buffered event needs no work, its step only shows the publication.
            return RunStepInstruction(kind=StepKind.EVENT, name=self._publish(effect), plan=_run_nothing())
        if isinstance(effect, Proceed) and self.proceed is not None:
            # An attempt is the step of the next middleware or of the handler.
            return self.proceed()
        if not isinstance(effect, self.allowed_effect_types):
            raise UnsupportedEffectError(effect)
        if isinstance(effect, DatabaseEffect) and not self.in_transaction:
            # A database effect outside a transaction runs as if the effectful called a transaction of this effect.
            return self.plan(_call_in_implicit_transaction(effect))
        if isinstance(effect, _HANDLED_EFFECT_TYPES):
            effect_call = EffectCall(
                message_id=self.execution.message_id,
                message=self.execution.message,
                effect_id=self.generate_effect_id(),
                effect=effect,
            )
            return CallEffectHandlerInstruction(call=effect_call)
        if isinstance(effect, ReadTransactionEffect | WriteTransactionEffect):
            return RunTransactionInstruction(
                transaction=effect.transaction,
                plan=_run_transaction(effect, self.for_transaction(effect.transaction)),
            )
        raise UnsupportedEffectError(effect)

    def for_transaction(self, transaction: AnyTransaction) -> Self:
        """Plans the effects of the transaction, their ids continue the ids of the effects around it."""
        return replace(
            self,
            allowed_effect_types=transaction.effect_types,
            # Events of a write transaction go where the events around it go.
            publication=_NO_PUBLICATION if transaction.read_only else self.publication,
            in_transaction=True,
            proceed=None,
        )

    def _publish(self, event: Event) -> MessageName:
        """Buffers the event for the outbox and returns its name."""
        event_types = self.publication.event_types
        if not isinstance(event, event_types):
            raise UnsupportedEventError(event, event_types)
        prepared_event = self.execution.declared_events.get(type(event))
        if prepared_event is None:
            raise EventNotDefinedError(type(event))
        event_def = prepared_event.event_def
        event_id = self.generate_effect_id()
        if event_def.handler_defs:
            self.publication.events.append(
                OutboxEvent(
                    event_id=event_id,
                    source_message_id=self.execution.message_id,
                    name=event_def.name,
                    version=event_def.version,
                    handlers=tuple(handler_def.name for handler_def in event_def.handler_defs),
                    event=event,
                )
            )
        return event_def.name


def _run_nothing() -> ExecutionPlan[None]:
    yield from ()


def _call_in_implicit_transaction(
    effect: DatabaseEffect[Any],
) -> ReadTransactionEffect[Any] | WriteTransactionEffect[Any]:
    if isinstance(effect, DatabaseReadEffect):
        return IMPLICIT_READ_TRANSACTION(effect)
    return IMPLICIT_WRITE_TRANSACTION(effect)


class OperationEngineImpl(OperationEngine):
    def __init__(
        self,
        command_defs: Collection[CommandDef[Any]] = (),
        query_defs: Collection[QueryDef[Any]] = (),
        event_defs: Collection[EventDef[Any]] = (),
        guard_defs: Collection[GuardDef[Any] | GuardInputDef[Any]] = (),
        middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] = (),
    ) -> None:
        message_defs = (*command_defs, *query_defs)
        check_middleware_defs(middleware_defs)
        self._check_message_defs(message_defs)
        self._check_event_defs(event_defs)
        self._check_event_types(command_defs, event_defs)
        self._guard_container: GuardContainer = GuardContainer(
            guard_defs=guard_defs,
            message_types=(
                *(message_def.message_type for message_def in message_defs),
                *(event_def.event_type for event_def in event_defs),
            ),
        )
        self._type_to_event: Mapping[type[Message[Any]], _PreparedEvent] = {
            event_def.event_type: self._prepare_event(event_def, middleware_defs) for event_def in event_defs
        }
        self._type_to_message: Mapping[type[Message[Any]], _PreparedMessage[MessageDef[Any]]] = {
            message_def.message_type: self._prepare_message(
                message_type=message_def.message_type,
                message_def=message_def,
                operation_name=message_def.name,
                default_middleware_defs=middleware_defs,
            )
            for message_def in message_defs
        }
        self._model: OperationEngineModel = self._make_model(middleware_defs)

    @staticmethod
    def _check_message_defs(message_defs: Collection[MessageDef[Any]]) -> None:
        # Commands and queries are executed by one `handle` and addressed by name from outside the process.
        check_unique(message_defs, lambda message_def: message_def.message_type, DuplicateMessageDefError)
        check_unique(message_defs, lambda message_def: message_def.name, DuplicateMessageDefError)

    @staticmethod
    def _check_event_types(command_defs: Collection[CommandDef[Any]], event_defs: Collection[EventDef[Any]]) -> None:
        """Each event of a handler is declared or is a base of a declared one, so a typo fails on start."""
        declared = {base for event_def in event_defs for base in event_def.event_type.__mro__}
        handler_defs = (
            *command_defs,
            *(handler_def for event_def in event_defs for handler_def in event_def.handler_defs),
        )
        for handler_def in handler_defs:
            for event_type in handler_def.event_types:
                if event_type not in declared:
                    raise EventNotDefinedError(event_type)

    @staticmethod
    def _check_event_defs(event_defs: Collection[EventDef[Any]]) -> None:
        # The outbox keeps the name of the event, so the name has to find the type when the event is read back.
        check_unique(event_defs, lambda event_def: event_def.event_type, DuplicateEventDefError)
        check_unique(event_defs, lambda event_def: event_def.name, DuplicateEventDefError)
        for event_def in event_defs:
            check_unique(
                defs=event_def.handler_defs,
                get_key=lambda handler_def: handler_def.name,
                duplicate_error_type=DuplicateEventHandlerDefError,
            )

    def _prepare_message[MessageDefT: _AnyMessageDef](
        self,
        message_type: type[Message[Any]],
        message_def: MessageDefT,
        operation_name: str,
        default_middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]],
    ) -> _PreparedMessage[MessageDefT]:
        middleware_defs = select_middleware_defs(message_def.middleware_defs, default_middleware_defs)
        # The dispatcher runs event handlers, and it has no caller whose inputs it could pass.
        prepare_guards = (
            self._guard_container.prepare_without_inputs
            if isinstance(message_def, EventHandlerDef)
            else self._guard_container.prepare
        )
        guards = prepare_guards(
            message_type=message_type,
            functions=(*(middleware_def.middleware for middleware_def in middleware_defs), message_def.handler),
        )
        return _PreparedMessage(
            message_def=message_def,
            operation_name=operation_name,
            guards=tuple(
                _PreparedGuard(step=step, stream=guard_stream(step.provider.key.name)) for step in guards.steps
            ),
            middlewares=tuple(
                MiddlewareModel(name=middleware_def.name, middleware=middleware)
                for middleware_def, middleware in zip(middleware_defs, guards.functions[:-1], strict=True)
            ),
            handler=guards.functions[-1],
            input_keys=guards.input_keys,
        )

    def _prepare_event(
        self,
        event_def: EventDef[Any],
        middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]],
    ) -> _PreparedEvent:
        # Handlers are prepared ahead of their execution so that errors in their definitions show up on start.
        return _PreparedEvent(
            event_def=event_def,
            handlers={
                handler_def.name: self._prepare_message(
                    message_type=event_def.event_type,
                    message_def=handler_def,
                    operation_name=event_handler_operation_name(event_def.name, handler_def.name),
                    default_middleware_defs=middleware_defs,
                )
                for handler_def in event_def.handler_defs
            },
        )

    def _make_model(self, middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]]) -> OperationEngineModel:
        event_types = tuple(prepared_event.event_def.event_type for prepared_event in self._type_to_event.values())
        return OperationEngineModel(
            messages=tuple(_make_handler_model(prepared, event_types) for prepared in self._type_to_message.values()),
            events=tuple(
                EventModel(
                    definition=prepared_event.event_def,
                    handlers=tuple(
                        _make_handler_model(prepared, event_types) for prepared in prepared_event.handlers.values()
                    ),
                )
                for prepared_event in self._type_to_event.values()
            ),
            guards=self._guard_container.guards,
            inputs=self._guard_container.input_keys,
            middlewares=middleware_defs,
        )

    @property
    def model(self) -> OperationEngineModel:
        return self._model

    def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        message_id: MessageId,
        inputs: Collection[object] = (),
    ) -> ExecutionPlan[ResultT]:
        prepared_message = self._type_to_message.get(type(message))
        if prepared_message is None:
            raise MessageNotDefinedError(type(message))
        return self._handle(prepared_message, message, message_id, inputs)

    def _handle(
        self,
        prepared_message: _PreparedMessage[MessageDef[Any]],
        message: Message[Any],
        message_id: MessageId,
        inputs: Collection[object],
    ) -> ExecutionPlan[Any]:
        # Inputs are matched inside the operation, so their error is the error of the operation.
        key_to_input = self._guard_container.match_inputs(inputs, prepared_message.input_keys)
        return (yield from self._run_operation(prepared_message, message, message_id, key_to_input))

    def deliver(
        self,
        event: Event,
        handler: EventHandlerName,
        message_id: MessageId,
    ) -> ExecutionPlan[None]:
        prepared_event = self._type_to_event.get(type(event))
        if prepared_event is None:
            raise EventNotDefinedError(type(event))
        prepared_handler = prepared_event.handlers.get(handler)
        if prepared_handler is None:
            raise EventHandlerNotDefinedError(type(event), handler)
        return self._run_operation(prepared_handler, event, message_id, {})

    def _run_operation[MessageDefT: _AnyMessageDef](
        self,
        prepared_message: _PreparedMessage[MessageDefT],
        message: Message[Any],
        message_id: MessageId,
        key_to_input: Mapping[DependencyKey, object],
    ) -> ExecutionPlan[Any]:
        message_def = prepared_message.message_def
        if not isinstance(message_def, QueryDef) and message_def.execution_mode != ExecutionMode.EPHEMERAL:
            raise NotImplementedError(f"Execution mode {message_def.execution_mode} is not implemented yet")
        execution = self._make_execution(message, message_id, key_to_input)
        return (yield from _run_chain(prepared_message, execution))

    def _make_execution(
        self,
        message: Message[Any],
        message_id: MessageId,
        key_to_input: Mapping[DependencyKey, object],
    ) -> _Execution:
        values = make_message_dependencies(message, message_id)
        values.update(key_to_input)
        return _Execution(
            message=message,
            message_id=message_id,
            values=values,
            message_uuid=parse_message_id(message_id),
            declared_events=self._type_to_event,
        )


def _make_handler_model[MessageDefT: _AnyMessageDef](
    prepared_message: _PreparedMessage[MessageDefT],
    declared_event_types: Sequence[type[Event]],
) -> HandlerModel[MessageDefT]:
    message_def = prepared_message.message_def
    handler_event_types = () if isinstance(message_def, QueryDef) else tuple(message_def.event_types)
    return HandlerModel(
        definition=message_def,
        middlewares=prepared_message.middlewares,
        guards=tuple(guard.step.provider.key for guard in prepared_message.guards),
        inputs=prepared_message.input_keys,
        # A declared base of events stands for its declared subclasses, the same check the engine makes on publishing.
        events=tuple(event_type for event_type in declared_event_types if issubclass(event_type, handler_event_types)),
        handler=prepared_message.handler,
    )


def _run_chain[MessageDefT: _AnyMessageDef](
    prepared_message: _PreparedMessage[MessageDefT],
    execution: _Execution,
) -> ExecutionPlan[Any]:
    """Runs the guards, then the middlewares from the outer one, then the handler, each one as a step."""
    yield from _run_guards(prepared_message.guards, execution)
    run_inner: Callable[[], ExecutionPlan[Any]] = partial(_run_handler, prepared_message, execution)
    for middleware in reversed(prepared_message.middlewares):
        run_inner = partial(_run_middleware, middleware, execution, run_inner)
    return (yield from run_inner())


def _run_guards(guards: Sequence[_PreparedGuard], execution: _Execution) -> ExecutionPlan[None]:
    for guard in guards:
        # Each guard has its own ids, so adding a guard does not shift the ids of the handler effects.
        planner = _EffectPlanner(
            execution=execution,
            allowed_effect_types=QUERY_EFFECT_TYPES,
            generate_effect_id=execution.effect_ids(guard.stream),
        )
        yield RunStepInstruction(
            kind=StepKind.GUARD,
            name=guard.name,
            plan=_run(guard.step.run(execution.values), planner),
        )


def _run_middleware(
    middleware: MiddlewareModel,
    execution: _Execution,
    run_inner: Callable[[], ExecutionPlan[Any]],
) -> ExecutionPlan[Any]:
    planner = _EffectPlanner(
        execution=execution,
        allowed_effect_types=_ANY_EFFECT_TYPES,
        generate_effect_id=execution.effect_ids(middleware_stream(middleware.name)),
        proceed=run_inner,
    )
    return (
        yield RunStepInstruction(
            kind=StepKind.MESSAGE_MIDDLEWARE,
            name=middleware.name,
            plan=_run(middleware.middleware.call(execution.values), planner),
        )
    )


def _run_handler[MessageDefT: _AnyMessageDef](
    prepared_message: _PreparedMessage[MessageDefT],
    execution: _Execution,
) -> ExecutionPlan[Any]:
    """Runs the handler as a step named like the operation."""
    return (
        yield RunStepInstruction(
            kind=StepKind.MESSAGE_HANDLER,
            name=prepared_message.operation_name,
            plan=_plan_handler(prepared_message, execution),
        )
    )


def _plan_handler[MessageDefT: _AnyMessageDef](
    prepared_message: _PreparedMessage[MessageDefT],
    execution: _Execution,
) -> ExecutionPlan[Any]:
    handler = prepared_message.handler
    match prepared_message.message_def:
        case AtomicCommandDef() | AtomicEventHandlerDef() as message_def:
            return _run_atomic_handler(handler, tuple(message_def.event_types), execution)
        case StagedCommandDef() | StagedEventHandlerDef() as message_def:
            return _run_staged_handler(handler, tuple(message_def.event_types), execution)
        case QueryDef():
            return _run_query_handler(handler, execution)


def _run_query_handler(handler: BoundFunction, execution: _Execution) -> ExecutionPlan[Any]:
    # Effect ids are derived from the message id so that replaying a message reproduces them.
    planner = _EffectPlanner(
        execution=execution,
        allowed_effect_types=QUERY_EFFECT_TYPES,
        generate_effect_id=execution.effect_ids(HANDLER_STREAM),
    )
    return (yield from _run(handler.call(execution.values), planner))


def _run_staged_handler(
    handler: BoundFunction,
    event_types: tuple[type[Event], ...],
    execution: _Execution,
) -> ExecutionPlan[Any]:
    planner = _EffectPlanner(
        execution=execution,
        allowed_effect_types=_ANY_EFFECT_TYPES,
        generate_effect_id=execution.effect_ids(HANDLER_STREAM),
    )
    # Each run buffers its own events, so a failed run publishes nothing.
    return _run_writing_events(
        run=lambda planner: _run(handler.call(execution.values), planner),
        planner=planner,
        event_types=event_types,
    )


def _run_atomic_handler(
    handler: BoundFunction,
    event_types: tuple[type[Event], ...],
    execution: _Execution,
) -> ExecutionPlan[Any]:
    # The write continues the ids of the reads, as if the handler yielded it.
    read_planner = _EffectPlanner(
        execution=execution,
        allowed_effect_types=QUERY_EFFECT_TYPES,
        generate_effect_id=execution.effect_ids(HANDLER_STREAM),
    )
    write = yield from _run(handler.call(execution.values), read_planner)
    if isinstance(write, DatabaseWriteEffect):
        # A single database write runs as if the handler returned a call of a transaction of this write.
        write = IMPLICIT_WRITE_TRANSACTION(write)
    if isinstance(write, WriteTransactionEffect):
        # The events of the transaction are written in it.
        transaction_plan = _run_writing_events(
            run=partial(_run_transaction, write),
            planner=read_planner.for_transaction(write.transaction),
            event_types=event_types,
        )
        return (yield RunTransactionInstruction(transaction=write.transaction, plan=transaction_plan))
    if isinstance(write, ExternalWriteEffect):
        write_planner = replace(read_planner, allowed_effect_types=_ANY_EFFECT_TYPES)
        return (yield from write_planner.plan(write))
    raise UnsupportedAtomicResultError(write)


def _run_writing_events[ResultT](
    run: Callable[[_EffectPlanner], ExecutionPlan[ResultT]],
    planner: _EffectPlanner,
    event_types: tuple[type[Event], ...],
) -> ExecutionPlan[ResultT]:
    """Runs the plan that may publish the events and then writes the published ones to the outbox."""
    events: _EventBuffer = []
    publishing_planner = replace(planner, publication=_Publication(event_types=event_types, events=events))
    result = yield from run(publishing_planner)
    if events:
        yield from publishing_planner.plan(WriteOutboxEffect(events=tuple(events)))
    return result


def _run_transaction(
    effect: ReadTransactionEffect[Any] | WriteTransactionEffect[Any, Any],
    planner: _EffectPlanner,
) -> ExecutionPlan[Any]:
    # Called in the plan so that an error of the call reaches the handler like other errors of the transaction.
    effectful = effect.transaction.function(*effect.args, **effect.kwargs)
    return (yield from _run(effectful, planner))


def _run[ResultT](
    effectful: Effectful[ResultT, Effect[Any] | Event],
    planner: _EffectPlanner,
) -> ExecutionPlan[ResultT]:
    try:
        effect = effectful.send(None)
        while True:
            effect_plan = planner.plan(effect)
            try:
                effect_result = yield from effect_plan
            except DefinitionError:
                raise
            except Exception as exc:  # noqa: BLE001 - the handler decides how to handle the error
                effect = effectful.throw(exc)
            else:
                effect = effectful.send(effect_result)
    except StopIteration as exc:
        return exc.value
    finally:
        effectful.close()
