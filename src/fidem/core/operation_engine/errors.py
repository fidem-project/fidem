from collections.abc import Collection
from typing import Any

from fidem.core.effects import Effect
from fidem.core.errors import DefinitionError, Error
from fidem.core.messages import Event, EventHandlerName, Message
from fidem.core.operation_engine.definitions import (
    AnyEventHandlerDef,
    EventDef,
    MessageDef,
)

__all__ = [
    "DuplicateEventDefError",
    "DuplicateEventHandlerDefError",
    "DuplicateMessageDefError",
    "EventHandlerNotDefinedError",
    "EventNotDefinedError",
    "MessageNotDefinedError",
    "UnsupportedAtomicResultError",
    "UnsupportedEffectError",
    "UnsupportedEventError",
]


class DuplicateMessageDefError(Error):
    """Commands and queries have the same type or the same name."""

    def __init__(self, message_defs: Collection[MessageDef[Any]]) -> None:
        super().__init__(message_defs)


class DuplicateEventDefError(Error):
    """Events have the same type or the same name."""

    def __init__(self, event_defs: Collection[EventDef[Any]]) -> None:
        super().__init__(event_defs)


class DuplicateEventHandlerDefError(Error):
    def __init__(self, handler_defs: Collection[AnyEventHandlerDef]) -> None:
        super().__init__(handler_defs)


class MessageNotDefinedError(DefinitionError):
    """No command or query of the type is declared."""

    def __init__(self, message_type: type[Message[Any]]) -> None:
        super().__init__(message_type)


class EventNotDefinedError(DefinitionError):
    def __init__(self, event_type: type[Event]) -> None:
        super().__init__(event_type)


class EventHandlerNotDefinedError(DefinitionError):
    def __init__(self, event_type: type[Event], handler: EventHandlerName) -> None:
        super().__init__(event_type, handler)


class UnsupportedEffectError(DefinitionError):
    def __init__(self, effect: Effect[Any]) -> None:
        super().__init__(effect)


class UnsupportedEventError(DefinitionError):
    """The event is not an instance of the events allowed where it is published, none are allowed outside handlers."""

    def __init__(self, event: Event, allowed: Collection[type[Event]]) -> None:
        super().__init__(event, allowed)


class UnsupportedAtomicResultError(DefinitionError):
    """An atomic handler returned something other than a write transaction effect, an external or a database write."""

    def __init__(self, result: object) -> None:
        super().__init__(result)
