"""Decorators of the user API: they mark functions and classes, and `Fidem` reduces the marks to the definitions
of the core.

A decorator returns the function or the class itself and reads no annotations, so a handler may refer to a class
declared below it. The annotations are read when `Fidem` resolves the mark into a definition.
"""

from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from types import GenericAlias, UnionType
from typing import Any, Final, Never, TypeAliasType, get_args, get_origin, overload

from fidem._functions import as_effectful, as_factory, is_plain_function
from fidem.core.di.core import (
    DependencyName,
    UnsupportedFunctionError,
    UnsupportedReturnTypeError,
    get_parameters,
    get_return_type,
)
from fidem.core.di.effects import EffectDependencyDef, EffectDependencyLifetime
from fidem.core.effects import Effect, EffectName, EffectVersion
from fidem.core.environment import EffectDef, EffectMiddleware
from fidem.core.guards import GuardDef, GuardInputDef
from fidem.core.messages import (
    ATOMIC_WRITE_TYPES,
    AtomicEffectful,
    Command,
    Event,
    EventHandlerName,
    MessageName,
    MessageVersion,
    Query,
    StagedEffectful,
)
from fidem.core.middlewares import MiddlewareDef, MiddlewareName
from fidem.core.operation_engine.definitions import (
    AtomicCommandDef,
    AtomicEventHandlerDef,
    CommandDef,
    EventDef,
    ExecutionMode,
    MessageMiddleware,
    MessageMiddlewareEffectful,
    QueryDef,
    StagedCommandDef,
    StagedEventHandlerDef,
)
from fidem.core.transactions import WriteTransactionEffect
from fidem.errors import AlreadyDeclaredError, HandledTypeError, UndeclaredClassError

__all__ = [
    "CoreDefinition",
    "EffectMiddlewares",
    "MessageMiddlewares",
    "command",
    "command_handler",
    "declared_definition",
    "dependency",
    "effect",
    "effect_handler",
    "effect_middleware",
    "event",
    "event_handler",
    "guard",
    "guard_input",
    "is_declared",
    "middleware",
    "middleware_def",
    "middleware_defs",
    "query",
    "query_handler",
]

type CoreDefinition = (
    CommandDef[Any]
    | QueryDef[Any]
    | EventDef[Any]
    | GuardDef[Any]
    | GuardInputDef[Any]
    | EffectDef[Any]
    | EffectDependencyDef[Any]
)
"""A definition of the core, `Fidem` accepts it as is."""
type MessageMiddlewares = Sequence[MessageMiddleware | MiddlewareDef[MessageMiddleware]]
"""Middlewares of messages in their order, a function is named after itself unless `@middleware` names it."""
type EffectMiddlewares = Sequence[EffectMiddleware | MiddlewareDef[EffectMiddleware]]
"""Middlewares of effects in their order."""


# ── Marks ─────────────────────────────────────────────────
# A decorator keeps a mark in the function or the class and returns it as is. A mark of a class holds no definition
# with the class: `@dataclass(slots=True)` below the decorator would replace the class.
_MARK_ATTRIBUTE: Final = "_fidem_mark"


class _Mark:
    """What a decorator declares about a function or a class."""


class _DefinitionMark(_Mark, ABC):
    """A mark that makes a definition of the core, discovery finds what it marks."""

    @abstractmethod
    def resolve(self, declared: Any, /) -> CoreDefinition:
        """Reads the annotations of the marked function or class and makes its definition."""
        raise NotImplementedError


def _marked[DeclaredT: Callable[..., object]](declared: DeclaredT, mark: _Mark) -> DeclaredT:
    if _mark_of(declared) is not None:
        raise AlreadyDeclaredError(declared)
    try:
        setattr(declared, _MARK_ATTRIBUTE, mark)
    except AttributeError as exc:
        # A bound method or a builtin keeps no attributes.
        raise UnsupportedFunctionError(declared) from exc
    return declared


def _mark_of(value: object) -> _Mark | None:
    """Reads the own mark, so a subclass of a declared class is another message or effect and declares its own."""
    mark: _Mark | None = getattr(value, "__dict__", {}).get(_MARK_ATTRIBUTE)
    return mark


def is_declared(value: object) -> bool:
    """Tells a function or a class that declares a definition, a middleware or a named class declares none."""
    return isinstance(_mark_of(value), _DefinitionMark)


def declared_definition(value: object) -> CoreDefinition | None:
    """Returns the definition a marked function or class declares."""
    mark = _mark_of(value)
    return mark.resolve(value) if isinstance(mark, _DefinitionMark) else None


# ── Classes ───────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class _NameMark(_Mark):
    """The stable name and the version a message or an effect is serialized and stored with."""

    name: str
    version: int


@dataclass(frozen=True, slots=True)
class _EventMark(_NameMark, _DefinitionMark):
    def resolve(self, declared: Any, /) -> EventDef[Any]:
        return EventDef(name=self.name, event_type=declared, version=self.version)


@dataclass(frozen=True, slots=True)
class _GuardInputMark(_DefinitionMark):
    name: DependencyName

    def resolve(self, declared: Any, /) -> GuardInputDef[Any]:
        return GuardInputDef(name=self.name, input_type=declared)


def command[CommandT: type[Command[Any]]](
    name: MessageName,
    *,
    version: MessageVersion = 1,
) -> Callable[[CommandT], CommandT]:
    """Declares the stable name and the version of a command class for serialization and storage."""
    return lambda command_type: _marked(command_type, _NameMark(name=name, version=version))


def query[QueryT: type[Query[Any]]](
    name: MessageName,
    *,
    version: MessageVersion = 1,
) -> Callable[[QueryT], QueryT]:
    """Declares the stable name and the version of a query class, the query is addressed by them from outside."""
    return lambda query_type: _marked(query_type, _NameMark(name=name, version=version))


def event[EventT: type[Event]](
    name: MessageName,
    *,
    version: MessageVersion = 1,
) -> Callable[[EventT], EventT]:
    """Declares an event: its stable name and version are stored in the outbox with each delivery."""
    return lambda event_type: _marked(event_type, _EventMark(name=name, version=version))


def effect[EffectT: type[Effect[Any]]](
    name: EffectName,
    *,
    version: EffectVersion = 1,
) -> Callable[[EffectT], EffectT]:
    """Declares the stable name and the version of an effect class, the journal of an operation stores them."""
    return lambda effect_type: _marked(effect_type, _NameMark(name=name, version=version))


def guard_input[InputT: type[Any]](name: DependencyName) -> Callable[[InputT], InputT]:
    """Declares the class of a value the caller passes into `handle` along with the message for the guards.

    The name addresses the input from outside the process, a guard parameter with the name chooses it among inputs and
    guards of one type.
    """
    return lambda input_type: _marked(input_type, _GuardInputMark(name=name))


def _required_name(function: Callable[..., object], named_type: type[Any]) -> _NameMark:
    mark = _mark_of(named_type)
    if not isinstance(mark, _NameMark):
        raise UndeclaredClassError(function, named_type)
    return mark


# ── Annotations ───────────────────────────────────────────
def _annotated_class(annotation: object) -> type[Any] | None:
    """Returns the class of an annotation, a generic class such as `Command[User]` gives its origin."""
    origin = get_origin(annotation) or annotation
    return origin if isinstance(origin, type) else None


def _handled_type[HandledT](function: Callable[..., object], base: type[HandledT]) -> type[HandledT]:
    """Returns the type of the only parameter annotated with a subclass of the base."""
    handled_types = [
        annotated
        for annotation in get_parameters(function).values()
        if (annotated := _annotated_class(annotation)) is not None and issubclass(annotated, base)
    ]
    if len(handled_types) != 1:
        raise HandledTypeError(function, handled_types)
    return handled_types[0]


@dataclass(frozen=True, slots=True)
class _HandlerSignature:
    """What the return type of a command or event handler declares."""

    atomic: bool
    event_types: tuple[type[Event], ...]


def _handler_signature(function: Callable[..., object]) -> _HandlerSignature:
    """Reads the kind of a handler and the events it publishes from its return type.

    A generator function returns `AtomicEffectful` or `StagedEffectful`, aliases of them count too. A plain function
    returns the write of an atomic handler, a write transaction, an external or a database write, or the result of a
    staged one. The events are the second argument of the generator type or of the write transaction.
    """
    return_type = get_return_type(function)
    if is_plain_function(function):
        returned = _annotated_class(return_type)
        atomic = returned is not None and issubclass(returned, ATOMIC_WRITE_TYPES)
        events = (
            _events_argument(get_args(return_type))
            if returned is not None and issubclass(returned, WriteTransactionEffect)
            else Never
        )
    else:
        alias, arguments = _effectful_alias(function, return_type)
        atomic = alias is AtomicEffectful
        events = _events_argument(arguments)
    return _HandlerSignature(atomic=atomic, event_types=_event_types(function, return_type, events))


def _effectful_alias(function: Callable[..., object], return_type: object) -> tuple[TypeAliasType, Sequence[object]]:
    """Expands aliases of the return type down to `AtomicEffectful` or `StagedEffectful` and their arguments."""
    annotation = return_type
    while isinstance(alias := get_origin(annotation) or annotation, TypeAliasType):
        arguments = get_args(annotation)
        if alias is AtomicEffectful or alias is StagedEffectful:
            return alias, arguments
        annotation = _expand_alias(alias, arguments)
    raise UnsupportedReturnTypeError(function, return_type)


def _expand_alias(alias: TypeAliasType, arguments: Sequence[object]) -> object:
    """Returns the value of the alias with its type parameters replaced by the arguments or by their defaults."""
    value = alias.__value__
    if not isinstance(value, GenericAlias) or not value.__parameters__:
        return value
    defaults = tuple(parameter.__default__ for parameter in alias.__type_params__[len(arguments) :])
    replacements = dict(zip(alias.__type_params__, (*arguments, *defaults), strict=True))
    return value[tuple(replacements[parameter] for parameter in value.__parameters__)]


def _events_argument(arguments: Sequence[object]) -> object:
    """Returns the events of a generator type or of a write transaction, they are its second argument."""
    return arguments[1] if len(arguments) > 1 else Never


def _event_types(function: Callable[..., object], return_type: object, events: object) -> tuple[type[Event], ...]:
    """Returns the classes of an event or of a union of events, `Never` gives none."""
    if events is Never:
        return ()
    members = get_args(events) if isinstance(events, UnionType) else (events,)
    event_types: list[type[Event]] = []
    for member in members:
        event_type = _annotated_class(member)
        if event_type is None or not issubclass(event_type, Event):
            raise UnsupportedReturnTypeError(function, return_type)
        event_types.append(event_type)
    return tuple(event_types)


# ── Marks of functions ────────────────────────────────────
@dataclass(frozen=True, slots=True)
class _MiddlewareMark(_Mark):
    """The name of a message or an effect middleware."""

    name: MiddlewareName


def _function_name(function: Callable[..., object], name: str) -> str:
    """An empty name declared by a decorator names the function after itself."""
    return name or function.__name__


def middleware_def[MiddlewareT: Callable[..., object]](
    middleware: MiddlewareT | MiddlewareDef[MiddlewareT],
) -> MiddlewareDef[MiddlewareT]:
    """Names a middleware function after itself unless its decorator names it."""
    if isinstance(middleware, MiddlewareDef):
        return middleware
    mark = _mark_of(middleware)
    name = _function_name(middleware, mark.name if isinstance(mark, _MiddlewareMark) else "")
    return MiddlewareDef(name=name, middleware=middleware)


def middleware_defs[MiddlewareT: Callable[..., object]](
    middlewares: Sequence[MiddlewareT | MiddlewareDef[MiddlewareT]],
) -> Sequence[MiddlewareDef[MiddlewareT]]:
    return tuple(middleware_def(middleware) for middleware in middlewares)


def _optional_middleware_defs[MiddlewareT: Callable[..., object]](
    middlewares: Sequence[MiddlewareT | MiddlewareDef[MiddlewareT]] | None,
) -> Sequence[MiddlewareDef[MiddlewareT]] | None:
    """`None` keeps the middlewares of `Fidem`."""
    return None if middlewares is None else middleware_defs(middlewares)


@dataclass(frozen=True, slots=True)
class _CommandHandlerMark(_DefinitionMark):
    middlewares: MessageMiddlewares | None
    mode: ExecutionMode

    def resolve(self, function: Any, /) -> CommandDef[Any]:
        command_type = _handled_type(function, Command)
        declared = _required_name(function, command_type)
        signature = _handler_signature(function)
        definition_type = AtomicCommandDef if signature.atomic else StagedCommandDef
        return definition_type(
            name=declared.name,
            message_type=command_type,
            handler=as_effectful(function),
            version=declared.version,
            middleware_defs=_optional_middleware_defs(self.middlewares),
            execution_mode=self.mode,
            event_types=signature.event_types,
        )


@dataclass(frozen=True, slots=True)
class _QueryHandlerMark(_DefinitionMark):
    middlewares: MessageMiddlewares | None

    def resolve(self, function: Any, /) -> QueryDef[Any]:
        query_type = _handled_type(function, Query)
        declared = _required_name(function, query_type)
        return QueryDef(
            name=declared.name,
            message_type=query_type,
            handler=as_effectful(function),
            version=declared.version,
            middleware_defs=_optional_middleware_defs(self.middlewares),
        )


@dataclass(frozen=True, slots=True)
class _EventHandlerMark(_DefinitionMark):
    name: EventHandlerName
    middlewares: MessageMiddlewares | None
    mode: ExecutionMode

    def resolve(self, function: Any, /) -> EventDef[Any]:
        """Makes the definition of the event with this handler only, `Fidem` merges the handlers of one event."""
        signature = _handler_signature(function)
        definition_type = AtomicEventHandlerDef if signature.atomic else StagedEventHandlerDef
        handler_def = definition_type(
            name=_function_name(function, self.name),
            handler=as_effectful(function),
            middleware_defs=_optional_middleware_defs(self.middlewares),
            execution_mode=self.mode,
            event_types=signature.event_types,
        )
        event_type = _handled_type(function, Event)
        declared = _required_name(function, event_type)
        return EventDef(
            name=declared.name,
            event_type=event_type,
            version=declared.version,
            handler_defs=(handler_def,),
        )


@dataclass(frozen=True, slots=True)
class _GuardMark(_DefinitionMark):
    name: DependencyName
    type: object

    def resolve(self, function: Any, /) -> GuardDef[Any]:
        return GuardDef(name=_function_name(function, self.name), guard=as_effectful(function), type=self.type)


@dataclass(frozen=True, slots=True)
class _EffectHandlerMark(_DefinitionMark):
    middlewares: EffectMiddlewares | None

    def resolve(self, function: Any, /) -> EffectDef[Any]:
        effect_type = _handled_type(function, Effect)
        declared = _required_name(function, effect_type)
        return EffectDef(
            name=declared.name,
            effect_type=effect_type,
            handler=function,
            version=declared.version,
            middleware_defs=_optional_middleware_defs(self.middlewares),
        )


@dataclass(frozen=True, slots=True)
class _DependencyMark(_DefinitionMark):
    lifetime: EffectDependencyLifetime
    name: DependencyName
    type: object

    def resolve(self, function: Any, /) -> EffectDependencyDef[Any]:
        return EffectDependencyDef(
            name=_function_name(function, self.name),
            factory=as_factory(function),
            lifetime=self.lifetime,
            type=self.type,
        )


# ── Decorators ────────────────────────────────────────────
type _Handler = Callable[..., object]
"""A generator function or a plain function, which `Fidem` makes a generator function of."""


@overload
def command_handler[FunctionT: _Handler](function: FunctionT, /) -> FunctionT: ...
@overload
def command_handler[FunctionT: _Handler](
    *,
    middlewares: MessageMiddlewares | None = None,
    mode: ExecutionMode = ExecutionMode.EPHEMERAL,
) -> Callable[[FunctionT], FunctionT]: ...
def command_handler[FunctionT: _Handler](
    function: FunctionT | None = None,
    /,
    *,
    middlewares: MessageMiddlewares | None = None,
    mode: ExecutionMode = ExecutionMode.EPHEMERAL,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares the handler of the command its parameter is annotated with, atomic or staged by its return type.

    A plain function yields no effects: an atomic one returns its write, a staged one returns its result.
    `middlewares` replace the middlewares of `Fidem`, `()` turns them off.
    """
    return _decorate(function, _CommandHandlerMark(middlewares=middlewares, mode=mode))


@overload
def query_handler[FunctionT: _Handler](function: FunctionT, /) -> FunctionT: ...
@overload
def query_handler[FunctionT: _Handler](
    *,
    middlewares: MessageMiddlewares | None = None,
) -> Callable[[FunctionT], FunctionT]: ...
def query_handler[FunctionT: _Handler](
    function: FunctionT | None = None,
    /,
    *,
    middlewares: MessageMiddlewares | None = None,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares the handler of the query its parameter is annotated with, a plain function yields no effects."""
    return _decorate(function, _QueryHandlerMark(middlewares=middlewares))


@overload
def event_handler[FunctionT: _Handler](function: FunctionT, /) -> FunctionT: ...
@overload
def event_handler[FunctionT: _Handler](
    *,
    name: EventHandlerName = "",
    middlewares: MessageMiddlewares | None = None,
    mode: ExecutionMode = ExecutionMode.EPHEMERAL,
) -> Callable[[FunctionT], FunctionT]: ...
def event_handler[FunctionT: _Handler](
    function: FunctionT | None = None,
    /,
    *,
    name: EventHandlerName = "",
    middlewares: MessageMiddlewares | None = None,
    mode: ExecutionMode = ExecutionMode.EPHEMERAL,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares a handler of the event its parameter is annotated with, atomic or staged by its return type.

    A plain function yields no effects as with `command_handler`. The name is stored in the outbox with each
    delivery, so renaming the function without `name` loses deliveries.
    """
    return _decorate(function, _EventHandlerMark(name=name, middlewares=middlewares, mode=mode))


@overload
def guard[FunctionT: _Handler](function: FunctionT, /) -> FunctionT: ...
@overload
def guard[FunctionT: _Handler](
    *,
    name: DependencyName = "",
    type: object = None,
) -> Callable[[FunctionT], FunctionT]: ...
def guard[FunctionT: _Handler](
    function: FunctionT | None = None,
    /,
    *,
    name: DependencyName = "",
    type: object = None,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares a guard, the handlers and the middlewares that take its value run only after it.

    A plain function checks without effects. The guard is named after the function unless `name` is set, and the type
    of the value the guard returns is used when `type` is not set.
    """
    return _decorate(function, _GuardMark(name=name, type=type))


type _AsyncFunction = Callable[..., Awaitable[object]]


@overload
def effect_handler[FunctionT: _AsyncFunction](function: FunctionT, /) -> FunctionT: ...
@overload
def effect_handler[FunctionT: _AsyncFunction](
    *,
    middlewares: EffectMiddlewares | None = None,
) -> Callable[[FunctionT], FunctionT]: ...
def effect_handler[FunctionT: _AsyncFunction](
    function: FunctionT | None = None,
    /,
    *,
    middlewares: EffectMiddlewares | None = None,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares the handler of the effect its parameter is annotated with.

    `middlewares` replace the effect middlewares of `Fidem`, `()` turns them off.
    """
    return _decorate(function, _EffectHandlerMark(middlewares=middlewares))


type _Factory = Callable[..., AsyncGenerator[Any]] | Callable[..., Awaitable[Any]]
"""An async generator function or an async function, which `Fidem` makes a factory of."""


@overload
def dependency[FunctionT: _Factory](function: FunctionT, /) -> FunctionT: ...
@overload
def dependency[FunctionT: _Factory](
    *,
    lifetime: EffectDependencyLifetime = EffectDependencyLifetime.APPLICATION,
    name: DependencyName = "",
    type: object = None,
) -> Callable[[FunctionT], FunctionT]: ...
def dependency[FunctionT: _Factory](
    function: FunctionT | None = None,
    /,
    *,
    lifetime: EffectDependencyLifetime = EffectDependencyLifetime.APPLICATION,
    name: DependencyName = "",
    type: object = None,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares the factory of a dependency of effect handlers, a service has the `SERVICE` lifetime.

    An async generator yields the dependency and closes it after, an async function returns a dependency that needs
    no closing. The dependency is named after the function unless `name` is set, and the type the factory yields or
    returns is used when `type` is not set.
    """
    return _decorate(function, _DependencyMark(lifetime=lifetime, name=name, type=type))


type _Middleware = Callable[..., MessageMiddlewareEffectful[Any]]


@overload
def middleware[FunctionT: _Middleware](function: FunctionT, /) -> FunctionT: ...
@overload
def middleware[FunctionT: _Middleware](*, name: MiddlewareName = "") -> Callable[[FunctionT], FunctionT]: ...
def middleware[FunctionT: _Middleware](
    function: FunctionT | None = None,
    /,
    *,
    name: MiddlewareName = "",
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares a middleware of messages with a stable name, the effect ids of the middleware depend on it.

    A plain function works as a middleware too and is named after itself. A middleware goes into an ordered list,
    so discovery does not find it.
    """
    return _decorate(function, _MiddlewareMark(name=name))


@overload
def effect_middleware[FunctionT: EffectMiddleware](function: FunctionT, /) -> FunctionT: ...
@overload
def effect_middleware[FunctionT: EffectMiddleware](
    *,
    name: MiddlewareName = "",
) -> Callable[[FunctionT], FunctionT]: ...
def effect_middleware[FunctionT: EffectMiddleware](
    function: FunctionT | None = None,
    /,
    *,
    name: MiddlewareName = "",
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Declares a middleware of effects with a name, a plain function works as one too and is named after itself."""
    return _decorate(function, _MiddlewareMark(name=name))


def _decorate[FunctionT: Callable[..., object]](
    function: FunctionT | None,
    mark: _Mark,
) -> FunctionT | Callable[[FunctionT], FunctionT]:
    """Marks the function, or returns the decorator that marks it when the decorator is called with options."""
    if function is None:
        return lambda decorated: _marked(decorated, mark)
    return _marked(function, mark)
