from collections.abc import AsyncGenerator, Generator
from dataclasses import dataclass
from typing import Any, Never

import pytest

from fidem import (
    AtomicEffectful,
    Command,
    DatabaseWriteEffect,
    EffectDependencyLifetime,
    Effectful,
    EffectId,
    Event,
    ExecutionMode,
    ExternalWriteEffect,
    InternalEffect,
    MessageId,
    MessageMiddlewareEffectful,
    Proceed,
    Query,
    QueryEffect,
    QueryEffectful,
    StagedEffectful,
    WriteTransactionEffect,
    command,
    command_handler,
    dependency,
    effect,
    effect_handler,
    effect_middleware,
    event,
    event_handler,
    guard,
    guard_input,
    instance,
    middleware,
    query,
    query_handler,
)
from fidem._decorators import declared_definition, is_declared, middleware_def
from fidem.core import (
    AtomicCommandDef,
    AtomicEventHandlerDef,
    EffectDef,
    EffectDependencyDef,
    EventDef,
    GuardDef,
    GuardInputDef,
    MissingAnnotationError,
    QueryDef,
    StagedCommandDef,
    StagedEventHandlerDef,
    UnsupportedFunctionError,
    UnsupportedReturnTypeError,
)
from fidem.core.di.core import get_parameters, get_return_type
from fidem.core.environment import CallNext
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.instructions import EffectCall
from fidem.errors import AlreadyDeclaredError, HandledTypeError, UndeclaredClassError
from tests.ids import type_name


@command("save", version=2)
@dataclass(frozen=True, slots=True)
class SaveCommand(Command[str]):
    value: str


@event("saved", version=3)
@dataclass(frozen=True, slots=True)
class SavedEvent(Event):
    value: str


@query("get", version=2)
@dataclass(frozen=True, slots=True)
class GetQuery(Query[str]):
    pass


@dataclass(frozen=True, slots=True)
class Settings:
    url: str


@dataclass(frozen=True, slots=True)
class UndeclaredCommand(Command[str]):
    pass


@effect("load", version=4)
@dataclass(frozen=True, slots=True)
class LoadEffect(InternalEffect[str]):
    pass


@effect("send")
@dataclass(frozen=True, slots=True)
class SendEffect(ExternalWriteEffect[str]):
    text: str


@effect("store")
@dataclass(frozen=True, slots=True)
class StoreEffect(DatabaseWriteEffect[str]):
    text: str


type SaveEffectful = AtomicEffectful[str]


@event("other")
@dataclass(frozen=True, slots=True)
class OtherEvent(Event):
    pass


type SavePublishingEffectful = StagedEffectful[str, SavedEvent]
type PublishingEffectful[ResultT, EventT: Event = Never] = StagedEffectful[ResultT, EventT]
type SwappedEffectful[EventT: Event, ResultT] = AtomicEffectful[ResultT, EventT]


# ── Handlers with events ──────────────────────────────────
@command_handler
def save_without_events(command: SaveCommand) -> StagedEffectful[str]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_never(command: SaveCommand) -> StagedEffectful[str, Never]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_event(command: SaveCommand) -> StagedEffectful[str, SavedEvent]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_union(command: SaveCommand) -> StagedEffectful[str, SavedEvent | OtherEvent]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_base_event(command: SaveCommand) -> StagedEffectful[str, Event]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_atomically_publishing_event(command: SaveCommand) -> AtomicEffectful[str, SavedEvent]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_with_alias(command: SaveCommand) -> SavePublishingEffectful:
    yield from ()
    raise NotImplementedError


@command_handler
def save_with_generic_alias(command: SaveCommand) -> PublishingEffectful[str, SavedEvent | OtherEvent]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_with_default_of_generic_alias(command: SaveCommand) -> PublishingEffectful[str]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_with_alias_of_swapped_parameters(command: SaveCommand) -> SwappedEffectful[SavedEvent, str]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_plainly_publishing_event(command: SaveCommand) -> WriteTransactionEffect[str, SavedEvent]:
    raise NotImplementedError


@command_handler
def save_plainly_without_events(command: SaveCommand) -> WriteTransactionEffect[str]:
    raise NotImplementedError


@command_handler
def save_plainly_with_external_write(command: SaveCommand) -> SendEffect:
    raise NotImplementedError


@command_handler
def save_publishing_any(command: SaveCommand) -> StagedEffectful[str, Any]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_type_parameter[EventT: Event](command: SaveCommand) -> StagedEffectful[str, EventT]:
    yield from ()
    raise NotImplementedError


@command_handler
def save_publishing_not_event(command: SaveCommand) -> StagedEffectful[str, int]:  # pyright: ignore[reportInvalidTypeForm, reportUnknownParameterType] - checks a class that is not an event
    yield from ()
    raise NotImplementedError


def assert_returns(generator: Generator[object, object, object], value: object) -> None:
    with pytest.raises(StopIteration) as exc_info:
        next(generator)
    assert exc_info.value.value == value


def logging_middleware() -> MessageMiddlewareEffectful[object]:
    return (yield from Proceed())


async def pass_effect(effect_call: EffectCall, call_next: CallNext) -> object:
    return await call_next()


# The decorator reads no annotations, so the handler may refer to a class declared below it.
@command_handler
def save_later(command: "LaterCommand") -> StagedEffectful[str]:
    yield from ()
    raise NotImplementedError


@command("later")
@dataclass(frozen=True, slots=True)
class LaterCommand(Command[str]):
    pass


class TestCommandHandler:
    def test_defines_staged_command_with_name_and_version_of_its_class(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> StagedEffectful[str]:
            yield from ()
            return command.value

        assert declared_definition(save) == StagedCommandDef(
            name="save",
            message_type=SaveCommand,
            handler=save,
            version=2,
        )

    def test_defines_atomic_command_by_return_type(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> AtomicEffectful[str]:
            yield from ()
            raise NotImplementedError

        assert isinstance(declared_definition(save), AtomicCommandDef)

    def test_defines_atomic_command_by_alias_of_its_return_type(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> SaveEffectful:
            yield from ()
            raise NotImplementedError

        assert isinstance(declared_definition(save), AtomicCommandDef)

    def test_passes_options(self) -> None:
        middleware_def = MiddlewareDef(name="named", middleware=logging_middleware)

        @command_handler(middlewares=[logging_middleware, middleware_def], mode=ExecutionMode.DURABLE)
        def save(command: SaveCommand) -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        definition = declared_definition(save)

        assert isinstance(definition, StagedCommandDef)
        assert definition.middleware_defs == (
            MiddlewareDef(name="logging_middleware", middleware=logging_middleware),
            middleware_def,
        )
        assert definition.execution_mode == ExecutionMode.DURABLE

    def test_keeps_no_middlewares(self) -> None:
        @command_handler(middlewares=())
        def save(command: SaveCommand) -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        definition = declared_definition(save)

        assert isinstance(definition, StagedCommandDef)
        assert definition.middleware_defs == ()

    def test_reads_annotations_of_classes_declared_after_handler(self) -> None:
        definition = declared_definition(save_later)

        assert isinstance(definition, StagedCommandDef)
        assert definition.message_type is LaterCommand

    def test_returns_function_itself(self) -> None:
        def save(command: SaveCommand) -> StagedEffectful[str]:
            yield from ()
            return command.value

        assert command_handler(save) is save

    def test_raises_unsupported_return_type_error_when_return_type_is_neither_atomic_nor_staged(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> Effectful[str, Any]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(UnsupportedReturnTypeError):
            declared_definition(save)

    def test_raises_handled_type_error_when_no_parameter_has_command_type(self) -> None:
        @command_handler
        def save() -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(HandledTypeError) as exc_info:
            declared_definition(save)

        assert exc_info.value.args == (save, [])

    def test_raises_handled_type_error_when_parameters_have_several_command_types(self) -> None:
        @command_handler
        def save(first: SaveCommand, second: UndeclaredCommand) -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(HandledTypeError) as exc_info:
            declared_definition(save)

        assert exc_info.value.args == (save, [SaveCommand, UndeclaredCommand])

    def test_raises_undeclared_class_error_when_command_class_has_no_command_decorator(self) -> None:
        @command_handler
        def save(command: UndeclaredCommand) -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(UndeclaredClassError) as exc_info:
            declared_definition(save)

        assert exc_info.value.args == (save, UndeclaredCommand)

    def test_raises_undeclared_class_error_when_only_base_of_command_class_is_declared(self) -> None:
        @dataclass(frozen=True, slots=True)
        class SubCommand(SaveCommand):
            pass

        @command_handler
        def save(command: SubCommand) -> StagedEffectful[str]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(UndeclaredClassError):
            declared_definition(save)


class TestPlainCommandHandler:
    def test_defines_staged_command_of_plain_function_with_result(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> str:
            return command.value

        definition = declared_definition(save)

        assert isinstance(definition, StagedCommandDef)
        assert_returns(definition.handler(command=SaveCommand("value")), "value")

    def test_defines_atomic_command_of_plain_function_with_write_transaction(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> WriteTransactionEffect[str]:
            raise NotImplementedError

        assert isinstance(declared_definition(save), AtomicCommandDef)

    def test_defines_atomic_command_of_plain_function_with_external_write(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> SendEffect:
            return SendEffect(command.value)

        definition = declared_definition(save)

        assert isinstance(definition, AtomicCommandDef)
        assert_returns(definition.handler(command=SaveCommand("value")), SendEffect("value"))

    def test_defines_atomic_command_of_plain_function_with_database_write(self) -> None:
        @command_handler
        def save(command: SaveCommand) -> StoreEffect:
            return StoreEffect(command.value)

        definition = declared_definition(save)

        assert isinstance(definition, AtomicCommandDef)
        assert_returns(definition.handler(command=SaveCommand("value")), StoreEffect("value"))

    def test_keeps_signature_of_plain_function_for_dependency_injection(self) -> None:
        @command_handler
        def save(command: SaveCommand, message_id: MessageId) -> str:
            raise NotImplementedError

        definition = declared_definition(save)

        assert isinstance(definition, StagedCommandDef)
        assert get_parameters(definition.handler) == {"command": SaveCommand, "message_id": MessageId}

    def test_raises_unsupported_return_type_error_for_async_function(self) -> None:
        @command_handler
        async def save(command: SaveCommand) -> str:
            raise NotImplementedError

        with pytest.raises(UnsupportedReturnTypeError):
            declared_definition(save)


class TestHandlerEvents:
    @pytest.mark.parametrize(
        argnames=("handler", "event_types"),
        argvalues=[
            (save_without_events, ()),
            (save_publishing_never, ()),
            (save_publishing_event, (SavedEvent,)),
            (save_publishing_union, (SavedEvent, OtherEvent)),
            (save_publishing_base_event, (Event,)),
            (save_atomically_publishing_event, (SavedEvent,)),
            (save_with_alias, (SavedEvent,)),
            (save_with_generic_alias, (SavedEvent, OtherEvent)),
            (save_with_default_of_generic_alias, ()),
            (save_with_alias_of_swapped_parameters, (SavedEvent,)),
            (save_plainly_publishing_event, (SavedEvent,)),
            (save_plainly_without_events, ()),
            (save_plainly_with_external_write, ()),
        ],
        ids=type_name,
    )
    def test_reads_events_from_return_type(self, handler: object, event_types: tuple[type[Event], ...]) -> None:
        definition = declared_definition(handler)

        assert isinstance(definition, StagedCommandDef | AtomicCommandDef)
        assert definition.event_types == event_types

    def test_reads_events_of_event_handler(self) -> None:
        @event_handler
        def record(event: SavedEvent) -> StagedEffectful[None, OtherEvent]:
            yield from ()
            raise NotImplementedError

        definition = declared_definition(record)

        assert isinstance(definition, EventDef)
        assert definition.handler_defs[0].event_types == (OtherEvent,)

    @pytest.mark.parametrize(
        "handler",
        [save_publishing_any, save_publishing_type_parameter, save_publishing_not_event],
        ids=type_name,
    )
    def test_raises_unsupported_return_type_error_when_events_are_not_event_classes(self, handler: object) -> None:
        with pytest.raises(UnsupportedReturnTypeError):
            declared_definition(handler)


class TestQueryHandler:
    def test_defines_query(self) -> None:
        @query_handler(middlewares=[logging_middleware])
        def get(query: GetQuery) -> QueryEffectful[str]:
            yield from ()
            raise NotImplementedError

        assert declared_definition(get) == QueryDef(
            name="get",
            message_type=GetQuery,
            handler=get,
            version=2,
            middleware_defs=(MiddlewareDef(name="logging_middleware", middleware=logging_middleware),),
        )

    def test_raises_undeclared_class_error_when_query_class_has_no_query_decorator(self) -> None:
        @dataclass(frozen=True, slots=True)
        class UndeclaredQuery(Query[str]):
            pass

        @query_handler
        def get(query: UndeclaredQuery) -> QueryEffectful[str]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(UndeclaredClassError) as exc_info:
            declared_definition(get)

        assert exc_info.value.args == (get, UndeclaredQuery)


class TestEventHandler:
    def test_defines_event_with_handler_named_after_function(self) -> None:
        @event_handler
        def record(event: SavedEvent) -> StagedEffectful[None]:
            yield from ()
            raise NotImplementedError

        assert declared_definition(record) == EventDef(
            name="saved",
            event_type=SavedEvent,
            version=3,
            handler_defs=(StagedEventHandlerDef(name="record", handler=record),),
        )

    def test_defines_atomic_handler_with_name(self) -> None:
        @event_handler(name="audit", mode=ExecutionMode.DURABLE)
        def record(event: SavedEvent) -> AtomicEffectful[None]:
            yield from ()
            raise NotImplementedError

        definition = declared_definition(record)

        assert isinstance(definition, EventDef)
        assert definition.handler_defs == (
            AtomicEventHandlerDef(name="audit", handler=record, execution_mode=ExecutionMode.DURABLE),
        )

    def test_raises_undeclared_class_error_when_event_class_has_no_event_decorator(self) -> None:
        @dataclass(frozen=True, slots=True)
        class UndeclaredEvent(Event):
            pass

        @event_handler
        def record(event: UndeclaredEvent) -> StagedEffectful[None]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(UndeclaredClassError):
            declared_definition(record)


class TestGuard:
    def test_defines_guard(self) -> None:
        @guard(name="user", type=str)
        def current_user() -> Effectful[str, QueryEffect]:
            yield from ()
            raise NotImplementedError

        assert declared_definition(current_user) == GuardDef(name="user", guard=current_user, type=str)

    def test_names_guard_after_function(self) -> None:
        @guard
        def current_user() -> Effectful[str, QueryEffect]:
            yield from ()
            raise NotImplementedError

        assert declared_definition(current_user) == GuardDef(name="current_user", guard=current_user)


class TestEffectHandler:
    def test_defines_effect_handler_by_effect_parameter_but_not_message_one(self) -> None:
        @effect_handler(middlewares=[pass_effect])
        async def load(command: SaveCommand, effect: LoadEffect, effect_id: EffectId) -> str:
            raise NotImplementedError

        assert declared_definition(load) == EffectDef(
            name="load",
            effect_type=LoadEffect,
            handler=load,
            version=4,
            middleware_defs=(MiddlewareDef("pass_effect", pass_effect),),
        )

    def test_keeps_middlewares_of_environment_without_middlewares(self) -> None:
        @effect_handler
        async def load(effect: LoadEffect) -> str:
            raise NotImplementedError

        assert declared_definition(load) == EffectDef(name="load", effect_type=LoadEffect, handler=load, version=4)

    def test_raises_undeclared_class_error_when_effect_class_has_no_effect_decorator(self) -> None:
        @dataclass(frozen=True, slots=True)
        class UndeclaredEffect(InternalEffect[str]):
            pass

        @effect_handler
        async def load(effect: UndeclaredEffect) -> str:
            raise NotImplementedError

        with pytest.raises(UndeclaredClassError) as exc_info:
            declared_definition(load)

        assert exc_info.value.args == (load, UndeclaredEffect)


class TestPlainFunctions:
    def test_makes_generator_of_plain_query_handler(self) -> None:
        @query_handler
        def get(query: GetQuery) -> str:
            return "value"

        definition = declared_definition(get)

        assert isinstance(definition, QueryDef)
        assert_returns(definition.handler(query=GetQuery()), "value")

    def test_makes_generator_of_plain_event_handler(self) -> None:
        @event_handler
        def record(event: SavedEvent) -> None:
            pass

        definition = declared_definition(record)

        assert isinstance(definition, EventDef)
        assert isinstance(definition.handler_defs[0], StagedEventHandlerDef)
        assert_returns(definition.handler_defs[0].handler(event=SavedEvent("value")), None)

    def test_makes_generator_of_plain_guard_with_its_value_type(self) -> None:
        @guard
        def current_user(command: SaveCommand) -> str:
            return command.value

        definition = declared_definition(current_user)

        assert isinstance(definition, GuardDef)
        assert get_return_type(definition.guard) == Effectful[str, Never]
        assert_returns(definition.guard(command=SaveCommand("value")), "value")


class TestPlainFunctionWithoutReturnType:
    def test_raises_missing_annotation_error(self) -> None:
        @guard
        def current_user(command: SaveCommand):
            raise NotImplementedError

        with pytest.raises(MissingAnnotationError) as exc_info:
            declared_definition(current_user)

        assert exc_info.value.args == (current_user, "return")


class TestAsyncGuard:
    def test_keeps_async_function_for_core_to_reject(self) -> None:
        @guard
        async def current_user(command: SaveCommand) -> str:
            raise NotImplementedError

        definition = declared_definition(current_user)

        assert isinstance(definition, GuardDef)
        assert definition.guard is current_user


class TestDependency:
    def test_defines_dependency(self) -> None:
        @dependency(lifetime=EffectDependencyLifetime.SERVICE, name="named", type=object)
        async def resource() -> AsyncGenerator[str]:
            yield "resource"

        assert declared_definition(resource) == EffectDependencyDef(
            name="named",
            factory=resource,
            lifetime=EffectDependencyLifetime.SERVICE,
            type=object,
        )

    def test_defines_application_dependency_by_default(self) -> None:
        @dependency
        async def resource() -> AsyncGenerator[str]:
            yield "resource"

        assert declared_definition(resource) == EffectDependencyDef(name="resource", factory=resource)

    async def test_makes_factory_of_async_function(self) -> None:
        @dependency
        async def settings(name: str) -> str:
            return f"settings of {name}"

        definition = declared_definition(settings)

        assert isinstance(definition, EffectDependencyDef)
        assert get_parameters(definition.factory) == {"name": str}
        assert get_return_type(definition.factory) == AsyncGenerator[str]
        assert [value async for value in definition.factory(name="app")] == ["settings of app"]


class TestMiddleware:
    def test_names_middleware_after_function(self) -> None:
        @middleware
        def log() -> MessageMiddlewareEffectful[object]:
            return (yield from Proceed())

        assert middleware_def(log) == MiddlewareDef(name="log", middleware=log)

    def test_names_middleware(self) -> None:
        @middleware(name="logging")
        def log() -> MessageMiddlewareEffectful[object]:
            return (yield from Proceed())

        assert middleware_def(log) == MiddlewareDef(name="logging", middleware=log)

    def test_declares_no_definition(self) -> None:
        @middleware
        def log() -> MessageMiddlewareEffectful[object]:
            return (yield from Proceed())

        assert not is_declared(log)
        assert declared_definition(log) is None


class TestEffectMiddleware:
    def test_defines_middleware_of_effects(self) -> None:
        @effect_middleware
        async def log(effect_call: EffectCall, call_next: CallNext) -> object:
            return await call_next()

        assert middleware_def(log) == MiddlewareDef("log", log)
        assert not is_declared(log)

    def test_names_middleware(self) -> None:
        @effect_middleware(name="logging")
        async def log(effect_call: EffectCall, call_next: CallNext) -> object:
            return await call_next()

        assert middleware_def(log) == MiddlewareDef("logging", log)

    def test_names_plain_function_after_itself(self) -> None:
        async def log(effect_call: EffectCall, call_next: CallNext) -> object:
            return await call_next()

        assert middleware_def(log) == MiddlewareDef("log", log)


class TestInstance:
    def test_names_dependency_after_path_of_class_of_object(self) -> None:
        definition = instance(Settings("db://"))

        assert definition.name == "tests.unit.user_api.test_decorators.Settings"
        assert definition.type is Settings

    def test_names_dependency(self) -> None:
        definition = instance(Settings("db://"), name="settings", type=object)

        assert definition.name == "settings"
        assert definition.type is object


class TestMarks:
    def test_raises_already_declared_error_when_function_is_declared_twice(self) -> None:
        @guard
        def current_user(command: SaveCommand) -> Effectful[str, QueryEffect]:
            yield from ()
            raise NotImplementedError

        with pytest.raises(AlreadyDeclaredError) as exc_info:
            command_handler(current_user)

        assert exc_info.value.args == (current_user,)

    def test_raises_unsupported_function_error_when_function_keeps_no_attributes(self) -> None:
        class Mailer:
            async def send(self, effect: LoadEffect) -> str:
                raise NotImplementedError

        send = Mailer().send

        with pytest.raises(UnsupportedFunctionError):
            effect_handler(send)

    def test_raises_already_declared_error_when_class_is_declared_twice(self) -> None:
        @event("token")
        class Token(Event):
            pass

        with pytest.raises(AlreadyDeclaredError) as exc_info:
            guard_input("token")(Token)

        assert exc_info.value.args == (Token,)

    def test_declares_nothing_for_plain_function(self) -> None:
        def plain() -> None:
            pass

        assert not is_declared(plain)
        assert declared_definition(plain) is None


class TestClasses:
    def test_returns_event_of_class_replaced_by_dataclass_with_slots(self) -> None:
        @dataclass(frozen=True, slots=True)
        @event("replaced")
        class ReplacedEvent(Event):
            value: str

        assert declared_definition(ReplacedEvent) == EventDef(name="replaced", event_type=ReplacedEvent)

    def test_returns_guard_input(self) -> None:
        @guard_input("token")
        class Token:
            pass

        assert declared_definition(Token) == GuardInputDef("token", Token)

    def test_declares_no_definition_for_command_class(self) -> None:
        assert not is_declared(SaveCommand)
        assert declared_definition(SaveCommand) is None

    def test_declares_no_definition_for_subclass_of_declared_event(self) -> None:
        class SubEvent(SavedEvent):
            pass

        assert declared_definition(SubEvent) is None
