"""The model of the operation engine: the resolved links of its definitions for those who show or check the application."""

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any

from fidem.core.di.core import BoundFunction, DependencyKey
from fidem.core.guards import GuardModel
from fidem.core.messages import Event, EventHandlerName, MessageName
from fidem.core.middlewares import MiddlewareDef, MiddlewareName
from fidem.core.operation_engine.definitions import AnyEventHandlerDef, EventDef, MessageDef, MessageMiddleware

__all__ = [
    "EventModel",
    "HandlerModel",
    "MiddlewareModel",
    "OperationEngineModel",
    "event_handler_operation_name",
]


@dataclass(frozen=True, slots=True)
class MiddlewareModel:
    """A message middleware."""

    name: MiddlewareName
    middleware: BoundFunction
    """The middleware with its parameters bound to the guard values."""


@dataclass(frozen=True, slots=True)
class HandlerModel[DefinitionT: MessageDef[Any] | AnyEventHandlerDef]:
    """A command, a query or a handler of an event as the engine runs it."""

    definition: DefinitionT
    middlewares: Sequence[MiddlewareModel]
    """The middlewares that run, from the outer one: the own ones of the handler replace the engine ones."""
    guards: Sequence[DependencyKey]
    """The guards that run, each one after its guards, the guards of the middlewares included."""
    inputs: Collection[DependencyKey]
    """The inputs the guards need."""
    events: Sequence[type[Event]]
    """The declared events the handler may publish, a declared base stands for its declared subclasses."""
    handler: BoundFunction
    """The handler with its parameters bound to the guard values."""


@dataclass(frozen=True, slots=True)
class EventModel:
    definition: EventDef[Any]
    handlers: Sequence[HandlerModel[AnyEventHandlerDef]]


@dataclass(frozen=True, slots=True)
class OperationEngineModel:
    messages: Sequence[HandlerModel[MessageDef[Any]]]
    """Commands and queries."""
    events: Sequence[EventModel]
    """Declared events, the ones without handlers included."""
    guards: Sequence[GuardModel]
    inputs: Sequence[DependencyKey]
    """Declared inputs of the guards."""
    middlewares: Sequence[MiddlewareDef[MessageMiddleware]]
    """The engine middlewares, the handlers without own ones run them."""


def event_handler_operation_name(event_name: MessageName, handler_name: EventHandlerName) -> str:
    """The name of the operation of a handler of an event: a handler is named only among the handlers of its event."""
    return f"{event_name}.{handler_name}"
