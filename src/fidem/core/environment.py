from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Collection, Generator, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AbstractContextManager, contextmanager
from dataclasses import dataclass, replace
from functools import partial
from inspect import iscoroutinefunction
from logging import getLogger
from types import TracebackType
from typing import Any, ClassVar, Final, Self

from fidem.core._functions import full_name
from fidem.core._ids import message_id_from_key, new_message_id
from fidem.core._validation import check_unique
from fidem.core.di.core import BoundFunction, DependencyKey, UnsupportedFunctionError
from fidem.core.di.effects import (
    DependencyModel,
    DependencyStepRunner,
    EffectDependencyContainer,
    EffectDependencyDef,
    EffectDependencyLifetime,
    PreparedEffectHandler,
    Scope,
    Scopes,
)
from fidem.core.effects import DatabaseEffect, Effect, EffectName, EffectVersion
from fidem.core.errors import DefinitionError, Error
from fidem.core.messages import Command, Event, EventHandlerName, Message, MessageId, MessageName, Query
from fidem.core.middlewares import MiddlewareDef, check_middleware_defs, select_middleware_defs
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
from fidem.core.operation_engine.model import OperationEngineModel, event_handler_operation_name
from fidem.core.transactions import AnyTransaction, TransactionContext

__all__ = [
    "ApplicationModel",
    "CallNext",
    "DuplicateEffectDefError",
    "EffectDef",
    "EffectMiddleware",
    "EffectModel",
    "EffectNotDefinedError",
    "Environment",
    "EnvironmentAlreadyStartedError",
    "EnvironmentImpl",
    "EnvironmentNotStartedError",
    "OperationObserver",
    "Step",
]

_logger = getLogger(__name__)


type CallNext = Callable[[], Awaitable[object]]
type EffectMiddleware = Callable[[EffectCall, CallNext], Awaitable[object]]


@dataclass(frozen=True, slots=True)
class EffectDef[EffectT: Effect[Any]]:
    name: EffectName
    """A stable name for serialization and storage, unique among the effects of the environment."""
    effect_type: type[EffectT]
    handler: Callable[..., Awaitable[object]]
    version: EffectVersion = 1
    """The version of the serialized effect and its result, it changes when they change incompatibly."""
    middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] | None = None
    """Replace the environment middlewares, `None` keeps them."""


@dataclass(frozen=True, slots=True)
class EffectModel:
    definition: EffectDef[Any]
    middlewares: Sequence[MiddlewareDef[EffectMiddleware]]
    """The middlewares that run, from the outer one: the own ones of the effect replace the environment ones."""
    handler: BoundFunction
    """The handler with its parameters bound to the dependencies."""


@dataclass(frozen=True, slots=True)
class ApplicationModel:
    """The resolved links of the definitions of the application for those who show or check it."""

    operation_engine: OperationEngineModel
    effects: Sequence[EffectModel]
    effect_middlewares: Sequence[MiddlewareDef[EffectMiddleware]]
    """The environment middlewares, the effects without own ones run them."""
    dependencies: Sequence[DependencyModel]
    """Builtin dependencies, then the declared ones."""

    @property
    def services(self) -> Sequence[DependencyModel]:
        """Declared dependencies of the `SERVICE` lifetime, the builtin `Environment` of this lifetime is no service."""
        return tuple(
            dependency
            for dependency in self.dependencies
            if dependency.lifetime is EffectDependencyLifetime.SERVICE and dependency.factory is not None
        )


@dataclass(frozen=True, slots=True, eq=False)
class Step:
    """A part of an operation with a start and a finish, the steps of an operation make a tree.

    The root step is the operation: a run of a command or a query by `handle` or of one handler of an event by
    `deliver`. Steps compare by identity: two concurrent runs with the same message id are two operations, and two
    attempts of `Proceed` are two steps.
    """

    kind: StepKind
    name: str
    """The name of what the step runs, an operation and a handler of an event are named `event.handler`."""
    message_id: MessageId
    """The message id of the operation of the step."""
    parent: "Step | None"
    """`None` for the operation."""


class OperationObserver:
    """Watches the steps of the operations of an environment, see `Environment.observe`.

    The methods do nothing by default, so a new method breaks no observer. They are called synchronously inside
    the operation and must not block, an exception of a method is logged and does not reach the operation.
    """

    def step_started(self, step: Step) -> None:
        """Called before the step runs, an operation starts before its message scope is made."""

    def step_finished(self, step: Step, error: BaseException | None) -> None:
        """Called after the step and its children, with the error of the step, a cancellation comes as `CancelledError`.

        An operation finishes after its message scope is closed.
        """


class Environment(AbstractAsyncContextManager["Environment", None], ABC):
    @property
    @abstractmethod
    def model(self) -> ApplicationModel:
        """The resolved links of the definitions, built once on creation."""
        raise NotImplementedError

    @abstractmethod
    async def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        *inputs: object,
        message_id: str | None = None,
    ) -> ResultT:
        """Runs the operation of the command or the query and returns its result, the guards get the inputs.

        `message_id` is a client key, the seed of the message id of the operation: the same key gives the same
        operation. Without it the operation gets a random message id, an empty one is a `ValueError`.
        """
        raise NotImplementedError

    @abstractmethod
    async def deliver(self, event: Event, handler: EventHandlerName, message_id: str) -> None:
        """Runs the operation of one handler of the event, the message id of the delivery goes to it as is."""
        raise NotImplementedError

    @abstractmethod
    def observe(self, observer: OperationObserver) -> AbstractContextManager[None]:
        """Connects the observer until the exit from the returned context, the environment may be not started yet.

        The observer sees the steps of the operations that start after the connection, while it is connected.
        Observers are called in the order of connection, each connection is its own even for the same observer.
        An undeclared message or handler and an invalid message id fail before the operation starts, so the
        observer sees nothing of them.
        """
        raise NotImplementedError


_ENVIRONMENT_KEY: Final = DependencyKey(name="environment", type=Environment)
"""The builtin dependency of services, through which they run messages."""


class DuplicateEffectDefError(Error):
    def __init__(self, effect_defs: Collection[EffectDef[Any]]) -> None:
        super().__init__(effect_defs)


class EffectNotDefinedError(DefinitionError):
    def __init__(self, effect_type: type[Effect[Any]]) -> None:
        super().__init__(effect_type)


class EnvironmentNotStartedError(Error):
    pass


class EnvironmentAlreadyStartedError(Error):
    pass


@dataclass(frozen=True, slots=True)
class _PreparedEffect:
    model: EffectModel
    handler: PreparedEffectHandler


@dataclass(slots=True, eq=False)
class _Subscription:
    """One connection of an observer, the same observer connected twice has two."""

    observer: OperationObserver
    connected: bool = True
    """Turns `False` on the exit from `observe`, an operation that started before keeps the subscription."""


@dataclass(frozen=True, slots=True)
class _Context:
    """Where the instructions of a plan of one operation run and which step they belong to."""

    scopes: Scopes
    subscriptions: tuple[_Subscription, ...]
    """Connected when the operation started."""
    message_id: MessageId
    step: Step | None = None
    """The step that runs, the parent of the steps it starts, `None` before the operation starts."""
    transaction_scope: Scope | None = None

    async def run_step[ResultT](
        self,
        kind: StepKind,
        name: str,
        run: Callable[["_Context"], Awaitable[ResultT]],
    ) -> ResultT:
        """Runs a step, `run` gets the context of its children."""
        step = self._new_step(kind, name)
        return await self._run(step, partial(run, replace(self, step=step)))

    def run_leaf_step[ResultT](
        self,
        kind: StepKind,
        name: str,
        run: Callable[[], Awaitable[ResultT]],
    ) -> Awaitable[ResultT]:
        """Runs a step without children, so it needs no context of its own: `replace` costs half of a step."""
        return self._run(self._new_step(kind, name), run)

    def dependency_step(self, kind: StepKind) -> DependencyStepRunner:
        """Runs the opening or the closing of a dependency as a step of the kind, named after the dependency."""
        return partial(self.run_leaf_step, kind)

    def _new_step(self, kind: StepKind, name: str) -> Step:
        return Step(kind=kind, name=name, message_id=self.message_id, parent=self.step)

    async def _run[ResultT](self, step: Step, run: Callable[[], Awaitable[ResultT]]) -> ResultT:
        for observer in self._observers():
            _notify(observer.step_started, step)
        try:
            result = await run()
        except BaseException as exc:
            # Notified here and not in `finally`: a local holding the error would keep its frames in a cycle.
            for observer in self._observers():
                _notify(observer.step_finished, step, exc)
            raise
        for observer in self._observers():
            _notify(observer.step_finished, step, None)
        return result

    def _observers(self) -> Iterator[OperationObserver]:
        return (subscription.observer for subscription in self.subscriptions if subscription.connected)


def _notify[*ArgsT](method: Callable[[Step, *ArgsT], None], step: Step, *args: *ArgsT) -> None:
    try:
        method(step, *args)
    except Exception:
        _logger.exception("Operation observer failed on %s %s", step.kind, step.name)


type _RunEffectLink = Callable[[_Context], Awaitable[object]]
"""Runs a middleware of an effect or its handler inside the step that calls it."""


async def _run_effect_middleware(
    middleware_def: MiddlewareDef[EffectMiddleware],
    effect_call: EffectCall,
    run_inner: _RunEffectLink,
    context: _Context,
) -> object:
    """Runs the middleware as a step, each call of its `call_next` runs the inner link inside this step."""
    return await context.run_step(
        StepKind.EFFECT_MIDDLEWARE,
        middleware_def.name,
        lambda middleware_context: middleware_def.middleware(effect_call, partial(run_inner, middleware_context)),
    )


class EnvironmentImpl(Environment):
    _NO_TRANSACTION_SCOPE: ClassVar[Scope] = Scope({})

    def __init__(
        self,
        operation_engine: OperationEngine,
        effect_defs: Collection[EffectDef[Any]] = (),
        dependency_defs: Collection[EffectDependencyDef[Any]] = (),
        effect_middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] = (),
    ) -> None:
        self._operation_engine: OperationEngine = operation_engine
        check_middleware_defs(effect_middleware_defs)
        type_to_effect_def = self._make_type_to_effect_def(effect_defs)
        self._dependency_container: EffectDependencyContainer = EffectDependencyContainer(
            dependency_defs=dependency_defs,
            effect_types=tuple(type_to_effect_def),
            service_dependencies={_ENVIRONMENT_KEY: self},
        )
        self._type_to_effect: Mapping[type[Effect[Any]], _PreparedEffect] = {
            effect_type: self._prepare_effect(effect_def, effect_middleware_defs)
            for effect_type, effect_def in type_to_effect_def.items()
        }
        self._model: ApplicationModel = ApplicationModel(
            operation_engine=operation_engine.model,
            effects=tuple(prepared_effect.model for prepared_effect in self._type_to_effect.values()),
            effect_middlewares=effect_middleware_defs,
            dependencies=self._dependency_container.dependencies,
        )
        self._message_names: Mapping[type[Message[Any]], MessageName] = {
            handler.definition.message_type: handler.definition.name for handler in operation_engine.model.messages
        }
        self._event_handler_names: Mapping[tuple[type[Event], EventHandlerName], str] = {
            (event.definition.event_type, handler.definition.name): event_handler_operation_name(
                event.definition.name,
                handler.definition.name,
            )
            for event in operation_engine.model.events
            for handler in event.handlers
        }
        # Replaced, not changed, so an operation keeps the subscriptions it started with without a copy.
        self._subscriptions: tuple[_Subscription, ...] = ()
        self._application_scope: Scope | None = None
        # Replaced on start, closing it before is a no-op.
        self._service_scope: Scope = Scope({})

    @staticmethod
    def _make_type_to_effect_def(
        effect_defs: Collection[EffectDef[Any]],
    ) -> Mapping[type[Effect[Any]], EffectDef[Any]]:
        check_unique(effect_defs, lambda effect_def: effect_def.effect_type, DuplicateEffectDefError)
        check_unique(effect_defs, lambda effect_def: effect_def.name, DuplicateEffectDefError)
        return {effect_def.effect_type: effect_def for effect_def in effect_defs}

    def _prepare_effect(
        self,
        effect_def: EffectDef[Any],
        effect_middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]],
    ) -> _PreparedEffect:
        middleware_defs = select_middleware_defs(effect_def.middleware_defs, effect_middleware_defs)
        for middleware_def in middleware_defs:
            if not iscoroutinefunction(middleware_def.middleware):
                raise UnsupportedFunctionError(middleware_def.middleware)
        handler = self._dependency_container.prepare_effect_handler(
            effect_type=effect_def.effect_type,
            handler=effect_def.handler,
            in_transaction=issubclass(effect_def.effect_type, DatabaseEffect),
        )
        return _PreparedEffect(
            model=EffectModel(
                definition=effect_def,
                middlewares=middleware_defs,
                handler=BoundFunction(
                    function=effect_def.handler,
                    arguments=tuple(scoped.argument for scoped in handler.arguments),
                ),
            ),
            handler=handler,
        )

    @property
    def model(self) -> ApplicationModel:
        return self._model

    async def __aenter__(self) -> Self:
        if self._application_scope is not None:
            raise EnvironmentAlreadyStartedError
        application_scope = await self._dependency_container.start()
        # Services run messages while they start and stop, so the application scope is set around them.
        self._application_scope = application_scope
        try:
            self._service_scope = await self._dependency_container.start_services(application_scope)
        except BaseException as exc:
            self._application_scope = None
            await self._dependency_container.stop(application_scope, exc)
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        application_scope = self._get_application_scope()
        try:
            await self._service_scope.close(exc)
        finally:
            self._application_scope = None
            await self._dependency_container.stop(application_scope, exc)

    def _get_application_scope(self) -> Scope:
        if self._application_scope is None:
            raise EnvironmentNotStartedError
        return self._application_scope

    async def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        *inputs: object,
        message_id: str | None = None,
    ) -> ResultT:
        resolved_message_id = new_message_id() if message_id is None else message_id_from_key(message_id)
        # The engine fails on an undeclared message here, before the operation starts.
        execution_plan = self._operation_engine.handle(message=message, message_id=resolved_message_id, inputs=inputs)
        kind = StepKind.QUERY_HANDLER if isinstance(message, Query) else StepKind.COMMAND_HANDLER
        return await self._run_operation(
            kind=kind,
            name=self._message_names[type(message)],
            message=message,
            message_id=resolved_message_id,
            execution_plan=execution_plan,
        )

    async def deliver(self, event: Event, handler: EventHandlerName, message_id: str) -> None:
        delivery_message_id = MessageId(message_id)
        # The engine fails on an undeclared event or handler here, before the operation starts.
        execution_plan = self._operation_engine.deliver(event=event, handler=handler, message_id=delivery_message_id)
        await self._run_operation(
            kind=StepKind.EVENT_HANDLER,
            name=self._event_handler_names[type(event), handler],
            message=event,
            message_id=delivery_message_id,
            execution_plan=execution_plan,
        )

    @contextmanager
    def observe(self, observer: OperationObserver) -> Generator[None]:
        subscription = _Subscription(observer)
        self._subscriptions = (*self._subscriptions, subscription)
        try:
            yield
        finally:
            # An operation that started before keeps the subscription, the flag stops its notifications.
            subscription.connected = False
            self._subscriptions = tuple(known for known in self._subscriptions if known is not subscription)

    async def _run_operation[ResultT](
        self,
        *,
        kind: StepKind,
        name: str,
        message: Message[ResultT],
        message_id: MessageId,
        execution_plan: ExecutionPlan[ResultT],
    ) -> ResultT:
        async def run(context: _Context) -> ResultT:
            # The operation is the root step, so its step includes the message scope.
            message_scope = self._dependency_container.make_message_scope(
                message,
                message_id,
                close_step=context.dependency_step(StepKind.DEPENDENCY_CLOSE),
            )
            async with message_scope:
                scopes = {**context.scopes, EffectDependencyLifetime.MESSAGE: message_scope}
                return await self._run_execution_plan(execution_plan, replace(context, scopes=scopes))

        context = _Context(
            scopes={EffectDependencyLifetime.APPLICATION: self._get_application_scope()},
            subscriptions=self._subscriptions,
            message_id=message_id,
        )
        return await context.run_step(kind, name, run)

    async def _run_execution_plan[ResultT](self, execution_plan: ExecutionPlan[ResultT], context: _Context) -> ResultT:
        try:
            instruction = execution_plan.send(None)
            while True:
                run_instruction = self._resolve_instruction(instruction, context)
                try:
                    instruction_result = await run_instruction()
                except Exception as exc:  # noqa: BLE001 - the execution plan decides how to handle the error
                    instruction = execution_plan.throw(exc)
                else:
                    instruction = execution_plan.send(instruction_result)
        except StopIteration as exc:
            return exc.value
        finally:
            execution_plan.close()

    def _resolve_instruction(self, instruction: Instruction[Any], context: _Context) -> CallNext:
        match instruction:
            case CallEffectHandlerInstruction(call=effect_call):
                effect_name = self._effect_name(type(effect_call.effect))
                return partial(context.run_step, StepKind.EFFECT, effect_name, partial(self._call_effect, effect_call))
            # A nested transaction would silently take another connection instead of joining the transaction.
            case RunTransactionInstruction(transaction=transaction, plan=plan) if context.transaction_scope is None:
                return partial(
                    context.run_step,
                    StepKind.TRANSACTION,
                    transaction.name,
                    partial(self._run_transaction, transaction, plan),
                )
            case RunStepInstruction(kind=kind, name=name, plan=plan):
                return partial(context.run_step, kind, name, partial(self._run_execution_plan, plan))
            case _:
                raise NotImplementedError(instruction)

    def _effect_name(self, effect_type: type[Effect[Any]]) -> str:
        """The name of the declared effect, an undeclared one is named after its type."""
        prepared_effect = self._type_to_effect.get(effect_type)
        return full_name(effect_type) if prepared_effect is None else prepared_effect.model.definition.name

    async def _call_effect(self, effect_call: EffectCall, context: _Context) -> object:
        """Runs the outer middleware of the effect, the last one runs the handler, each one as a step."""
        prepared_effect = self._get_effect(type(effect_call.effect))
        run_link: _RunEffectLink = partial(self._call_effect_handler, prepared_effect, effect_call)
        for middleware_def in reversed(prepared_effect.model.middlewares):
            run_link = partial(_run_effect_middleware, middleware_def, effect_call, run_link)
        return await run_link(context)

    def _get_effect(self, effect_type: type[Effect[Any]]) -> _PreparedEffect:
        prepared_effect = self._type_to_effect.get(effect_type)
        if prepared_effect is None:
            raise EffectNotDefinedError(effect_type)
        return prepared_effect

    async def _run_transaction(
        self, transaction: AnyTransaction, plan: ExecutionPlan[Any], context: _Context
    ) -> object:
        transaction_context = TransactionContext(transaction=transaction)
        transaction_scope = self._dependency_container.make_transaction_scope(
            transaction_context,
            close_step=context.dependency_step(StepKind.DEPENDENCY_CLOSE),
        )
        async with transaction_scope:
            return await self._run_execution_plan(plan, replace(context, transaction_scope=transaction_scope))

    async def _call_effect_handler(
        self,
        prepared_effect: _PreparedEffect,
        effect_call: EffectCall,
        context: _Context,
    ) -> object:
        """Opens the dependencies of the handler, runs it as a step and closes the dependencies of the effect."""
        effect_scope = self._dependency_container.make_effect_scope(
            effect_call.effect,
            effect_call.effect_id,
            close_step=context.dependency_step(StepKind.DEPENDENCY_CLOSE),
        )
        transaction_scope = context.transaction_scope
        async with effect_scope:
            effect_scopes = {
                **context.scopes,
                EffectDependencyLifetime.TRANSACTION: (
                    self._NO_TRANSACTION_SCOPE if transaction_scope is None else transaction_scope
                ),
                EffectDependencyLifetime.EFFECT: effect_scope,
            }
            await prepared_effect.handler.resolve(
                effect_scopes,
                open_step=context.dependency_step(StepKind.DEPENDENCY_OPEN),
            )
            return await context.run_leaf_step(
                StepKind.EFFECT_HANDLER,
                prepared_effect.model.definition.name,
                partial(prepared_effect.handler.call, effect_scopes),
            )
