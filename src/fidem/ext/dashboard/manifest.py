"""The manifest: the code of a role in JSON for the dashboard, built from the model of the application."""

from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import is_dataclass
from hashlib import sha256
from inspect import cleandoc
from json import dumps
from operator import itemgetter
from types import NoneType, UnionType, get_original_bases
from typing import Annotated, Any, Final, Literal, TypeVar, Union, get_args, get_origin  # pyright: ignore[reportDeprecated] - `Optional[X]` has the origin `Union` before Python 3.14

from fidem.core import (
    ApplicationModel,
    AtomicCommandDef,
    AtomicEventHandlerDef,
    BoundFunction,
    Codec,
    Command,
    DependencyKey,
    DependencyModel,
    Effect,
    EffectDependencyLifetime,
    EffectMiddleware,
    EffectModel,
    EventModel,
    GuardModel,
    HandlerModel,
    JsonSchema,
    MessageDef,
    MiddlewareDef,
    OperationEngineModel,
    Query,
    QueryDef,
    Serializer,
    UnsupportedTypeError,
    event_handler_operation_name,
)
from fidem.core.messages import Event
from fidem.ext.dashboard import protocol
from fidem.ext.dashboard.protocol import (
    Argument,
    Dependency,
    Function,
    Guard,
    Input,
    Lifetime,
    Manifest,
    Middleware,
)

__all__ = [
    "build_manifest",
    "manifest_hash",
    "object_path",
    "result_codec",
    "result_type",
    "serializer_error",
]

_UNION_ORIGINS: Final[Collection[object]] = (UnionType, Union)  # pyright: ignore[reportDeprecated] - `Optional[X]` has the origin `Union` before Python 3.14

_LIFETIMES: Final[Mapping[EffectDependencyLifetime, Lifetime]] = {
    EffectDependencyLifetime.APPLICATION: "application",
    EffectDependencyLifetime.SERVICE: "service",
    EffectDependencyLifetime.MESSAGE: "message",
    EffectDependencyLifetime.TRANSACTION: "transaction",
    EffectDependencyLifetime.EFFECT: "effect",
}


def build_manifest(model: ApplicationModel, serializer: Serializer) -> Manifest:
    """JSON Schema comes from the serializer, a type it does not support gets the text of the error instead."""
    builder = _ManifestBuilder(model, serializer)
    engine = model.operation_engine
    return Manifest(
        commands=_by_name(
            builder.command(message) for message in engine.messages if not isinstance(message.definition, QueryDef)
        ),
        queries=_by_name(
            builder.query(message) for message in engine.messages if isinstance(message.definition, QueryDef)
        ),
        events=_by_name(builder.event(event) for event in engine.events),
        message_middlewares=_shared(
            middleware
            for operation, handler in _handlers(engine)
            for middleware in builder.middlewares(operation, handler)
        ),
        guards=_by_name(_guard(guard) for guard in engine.guards),
        inputs=_by_name(builder.input(key) for key in engine.inputs),
        effects=_by_name(_effect(effect, model.effect_middlewares) for effect in model.effects),
        effect_middlewares=_shared(
            middleware
            for effect in model.effects
            for middleware in _effect_middlewares(effect, model.effect_middlewares)
        ),
        dependencies=_by_name(_dependency(dependency) for dependency in model.dependencies),
    )


def manifest_hash(manifest: Manifest) -> str:
    """SHA-256 in hex of the canonical JSON: sorted keys and no spaces, so equal manifests give equal hashes."""
    return sha256(dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


class _ManifestBuilder:
    """Builds the entries of messages, which need the serializer, the names of the events and the engine middlewares."""

    def __init__(self, model: ApplicationModel, serializer: Serializer) -> None:
        self._serializer: Final = serializer
        self._middleware_defs: Final = model.operation_engine.middlewares
        self._event_names: Final[Mapping[type[Event], str]] = {
            event.definition.event_type: event.definition.name for event in model.operation_engine.events
        }

    def command(self, message: HandlerModel[MessageDef[Any]]) -> protocol.Command:
        return protocol.Command(
            **self.query(message),
            kind="atomic" if isinstance(message.definition, AtomicCommandDef) else "staged",
            events=self._events(message.events),
        )

    def query(self, message: HandlerModel[MessageDef[Any]]) -> protocol.Query:
        definition = message.definition
        return protocol.Query(
            **self._message(definition.name, definition.version, definition.message_type),
            **self._result(definition.message_type),
            **self._handled(definition.name, message),
        )

    def event(self, event: EventModel) -> protocol.Event:
        definition = event.definition
        return protocol.Event(
            **self._message(definition.name, definition.version, definition.event_type),
            handlers=_by_name(
                protocol.EventHandler(
                    **self._handled(event_handler_operation_name(definition.name, handler.definition.name), handler),
                    name=handler.definition.name,
                    kind="atomic" if isinstance(handler.definition, AtomicEventHandlerDef) else "staged",
                    events=self._events(handler.events),
                )
                for handler in event.handlers
            ),
        )

    def input(self, key: DependencyKey) -> Input:
        schema, schema_error = self._schema(key.type)
        return Input(
            name=key.name,
            type=_type_name(key.type),
            doc=_doc(key.type),
            schema=schema,
            schema_error=schema_error,
        )

    def middlewares(self, operation: str, handler: HandlerModel[Any]) -> Sequence[Middleware]:
        own_defs = handler.definition.middleware_defs
        return _named(
            operation,
            self._middleware_defs,
            self._middleware_defs if own_defs is None else own_defs,
            [_function(middleware.middleware) for middleware in handler.middlewares],
        )

    def _handled(self, operation: str, handler: HandlerModel[Any]) -> protocol.HandlerFields:
        return protocol.HandlerFields(
            handler=_function(handler.handler),
            middlewares=[middleware["name"] for middleware in self.middlewares(operation, handler)],
            guards=[key.name for key in handler.guards],
            inputs=sorted(key.name for key in handler.inputs),
        )

    def _message(self, name: str, version: int, message_type: type[Any]) -> protocol.MessageFields:
        schema, schema_error = self._schema(message_type)
        return protocol.MessageFields(
            name=name,
            version=version,
            type=_type_name(message_type),
            doc=_doc(message_type),
            schema=schema,
            schema_error=schema_error,
        )

    def _result(self, message_type: type[Any]) -> protocol.ResultFields:
        codec = result_codec(self._serializer, message_type)
        return protocol.ResultFields(
            result=_type_name(result_type(message_type)),
            result_schema=None if isinstance(codec, str) else codec.json_schema(),
            result_schema_error=codec if isinstance(codec, str) else None,
        )

    def _schema(self, type_: object) -> tuple[JsonSchema | None, str | None]:
        try:
            return self._serializer.codec(type_).json_schema(), None
        except UnsupportedTypeError as error:
            return None, serializer_error(error)

    def _events(self, event_types: Iterable[type[Event]]) -> Sequence[str]:
        return sorted(self._event_names[event_type] for event_type in event_types)


def _handlers(engine: OperationEngineModel) -> Iterator[tuple[str, HandlerModel[Any]]]:
    """Commands, queries and event handlers with the names of their operations."""
    for message in engine.messages:
        yield message.definition.name, message
    for event in engine.events:
        for handler in event.handlers:
            yield event_handler_operation_name(event.definition.name, handler.definition.name), handler


def _effect_middlewares(
    effect: EffectModel,
    default_defs: Sequence[MiddlewareDef[EffectMiddleware]],
) -> Sequence[Middleware]:
    """An effect middleware gets only the call and the next step, so it binds nothing."""
    return _named(
        effect.definition.name,
        default_defs,
        effect.middlewares,
        [
            _function(BoundFunction(function=middleware_def.middleware, arguments=()))
            for middleware_def in effect.middlewares
        ],
    )


def _named(
    operation: str,
    default_defs: Sequence[MiddlewareDef[Any]],
    middleware_defs: Sequence[MiddlewareDef[Any]],
    functions: Sequence[Function],
) -> Sequence[Middleware]:
    """A middleware of the own list of the operation is `operation.middleware`: the own list may give the name of
    a shared middleware to another one. The declaration of a shared middleware keeps its name in the own list too."""
    return [
        Middleware(
            name=middleware_def.name if middleware_def in default_defs else f"{operation}.{middleware_def.name}",
            function=function,
        )
        for middleware_def, function in zip(middleware_defs, functions, strict=True)
    ]


def _shared(middlewares: Iterable[Middleware]) -> Sequence[Middleware]:
    """Each middleware once: a name without an operation is one shared declaration."""
    return _by_name({middleware["name"]: middleware for middleware in middlewares}.values())


def _guard(guard: GuardModel) -> Guard:
    return Guard(name=guard.key.name, type=_type_name(guard.key.type), function=_function(guard.guard))


def _effect(effect: EffectModel, default_defs: Sequence[MiddlewareDef[EffectMiddleware]]) -> protocol.Effect:
    definition = effect.definition
    effect_type = definition.effect_type
    return protocol.Effect(
        name=definition.name,
        version=definition.version,
        type=_type_name(effect_type),
        # The taxonomy of effects is the module of `Effect`, the nearest of its classes is the category.
        category=next(base for base in effect_type.__mro__ if base.__module__ == Effect.__module__).__name__,
        doc=_doc(effect_type),
        handler=_function(effect.handler),
        middlewares=[middleware["name"] for middleware in _effect_middlewares(effect, default_defs)],
    )


def _dependency(dependency: DependencyModel) -> Dependency:
    return Dependency(
        name=dependency.key.name,
        type=_type_name(dependency.key.type),
        lifetime=_LIFETIMES[dependency.lifetime],
        factory=None if dependency.factory is None else _function(dependency.factory),
    )


def _function(function: BoundFunction) -> Function:
    return Function(
        path=object_path(function.function),
        doc=_doc(function.function),
        arguments=[
            Argument(parameter=argument.parameter, dependency=argument.key.name) for argument in function.arguments
        ],
    )


def result_codec(serializer: Serializer, message_type: type[Any]) -> Codec[Any] | str:
    """The codec of the result of the command or the query, or why the serializer has none."""
    result = result_type(message_type)
    if isinstance(result, TypeVar):
        return f"The result is the type variable {result.__name__}"
    try:
        return serializer.codec(result)
    except UnsupportedTypeError as error:
        return serializer_error(error)


def serializer_error(error: Exception) -> str:
    """The error of the serializer itself rather than the wrapper of fidem: the type and the text."""
    cause = error.__cause__ or error
    return f"{type(cause).__name__}: {cause}"


def result_type(message_type: type[Any]) -> object:
    """The argument of `Command` or `Query` in the bases, `Any` when a base has none, as for a bare generic."""
    for cls in message_type.__mro__:
        for base in get_original_bases(cls):
            if get_origin(base) in {Command, Query}:
                [argument] = get_args(base)
                return argument
    return Any


def _doc(declared: object) -> str | None:
    """The own docstring, a class does not inherit it and the one generated by `@dataclass` is dropped."""
    doc = getattr(declared, "__doc__", None)
    if not doc or _is_generated_by_dataclass(declared, doc):
        return None
    return cleandoc(doc)


def _is_generated_by_dataclass(declared: object, doc: str) -> bool:
    """`@dataclass` writes the signature of the class as its docstring when the class has none."""
    return isinstance(declared, type) and is_dataclass(declared) and doc.startswith(f"{declared.__name__}(")


def _type_name(type_: object) -> str:
    """Like the annotation in `typing`, with the paths of the classes and without the metadata of `Annotated`."""
    origin = get_origin(type_)
    arguments = get_args(type_)
    if origin is Annotated:
        return _type_name(arguments[0])
    if origin in _UNION_ORIGINS:
        return " | ".join(_type_name(argument) for argument in arguments)
    if origin is Literal:
        return f"typing.Literal[{', '.join(repr(argument) for argument in arguments)}]"
    if origin is not None:
        return f"{_type_name(origin)}[{', '.join(_type_name(argument) for argument in arguments)}]"
    if type_ is None or type_ is NoneType:
        return "None"
    if type_ is Ellipsis:
        return "..."
    if isinstance(type_, list):
        # The parameters of `Callable`.
        return f"[{', '.join(_type_name(argument) for argument in type_)}]"
    return object_path(type_)


def object_path(declared: object) -> str:
    """`module.qualname`, builtins without the module, an object without a name by its class."""
    name = getattr(declared, "__qualname__", None) or getattr(declared, "__name__", None)
    if not isinstance(name, str):
        return object_path(type(declared))
    module = getattr(declared, "__module__", None)
    if module is None or module == "builtins":
        return name
    return f"{module}.{name}"


def _by_name[EntryT: Mapping[str, Any]](entries: Iterable[EntryT]) -> Sequence[EntryT]:
    return sorted(entries, key=itemgetter("name"))
