from collections.abc import Callable, Generator
from typing import Any, Final, Never, Self

from fidem.core.effects import (
    DatabaseReadEffect,
    DatabaseWriteEffect,
    Effect,
    Effectful,
    ExternalReadEffect,
    ExternalWriteEffect,
    HandledEffect,
    InternalEffect,
)
from fidem.core.transactions import ReadTransactionEffect, WriteTransactionEffect

__all__ = [
    "ATOMIC_WRITE_TYPES",
    "QUERY_EFFECT_TYPES",
    "AtomicEffectful",
    "AtomicHandler",
    "Command",
    "Event",
    "EventHandlerName",
    "Message",
    "MessageId",
    "MessageName",
    "MessageVersion",
    "Query",
    "QueryEffect",
    "QueryEffectful",
    "QueryHandler",
    "StagedEffect",
    "StagedEffectful",
    "StagedHandler",
]


class Message[ResultT]:
    """An input of the business logic, `ResultT` is the result of its operation.

    A message is not an effect: a handler publishes only events, and only those its type declares.
    """


class MessageId(str):
    """The id of an operation: a repeat of the message with the same id repeats the operation."""


type MessageName = str
type MessageVersion = int
type EventHandlerName = str


class Command[ResultT](Message[ResultT]):
    pass


class Query[ResultT](Message[ResultT]):
    pass


class Event(Message[None]):
    def __iter__(self) -> Generator[Self]:
        """Publishes the event, `yield from event` reads like a call of an effect."""
        yield self


type QueryEffect = InternalEffect[Any] | ExternalReadEffect[Any] | DatabaseReadEffect[Any] | ReadTransactionEffect[Any]
"""Effects that only read, which a query handler, a guard and the first phase of an atomic handler may yield."""
QUERY_EFFECT_TYPES: Final[tuple[type[Effect[Any]], ...]] = (
    InternalEffect,
    ExternalReadEffect,
    DatabaseReadEffect,
    ReadTransactionEffect,
)
"""Runtime counterpart of `QueryEffect`."""
type QueryEffectful[ResultT] = Effectful[ResultT, QueryEffect]
"""The generator of a query handler."""
type QueryHandler[ResultT] = Callable[..., QueryEffectful[ResultT]]
type AtomicEffectful[ResultT, EventT: Event = Never] = Effectful[
    WriteTransactionEffect[ResultT, EventT] | ExternalWriteEffect[ResultT] | DatabaseWriteEffect[ResultT],
    QueryEffect,
]
"""The generator of an atomic handler."""
ATOMIC_WRITE_TYPES: Final[tuple[type[Effect[Any]], ...]] = (
    WriteTransactionEffect,
    ExternalWriteEffect,
    DatabaseWriteEffect,
)
"""Runtime counterpart of the writes `AtomicEffectful` returns."""
type AtomicHandler[ResultT, EventT: Event = Never] = Callable[..., AtomicEffectful[ResultT, EventT]]
type StagedEffect[EventT: Event = Never] = (
    HandledEffect[Any] | ReadTransactionEffect[Any] | WriteTransactionEffect[Any, EventT]
)
"""Effects a staged handler may yield, its write transactions publish only the events `EventT`."""
type StagedEffectful[ResultT, EventT: Event = Never] = Effectful[ResultT, StagedEffect[EventT] | EventT]
"""The generator of a staged handler, `EventT` are the events it publishes."""
type StagedHandler[ResultT, EventT: Event = Never] = Callable[..., StagedEffectful[ResultT, EventT]]
