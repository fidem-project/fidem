from collections.abc import Callable
from typing import Any, Final, Never

from fidem.core.effects import (
    DatabaseReadEffect,
    DatabaseWriteEffect,
    Effect,
    Effectful,
    ExternalReadEffect,
    ExternalWriteEffect,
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
    "StagedEffectful",
    "StagedHandler",
]


class Message[ResultT](Effect[ResultT]):
    pass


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
    pass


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
type StagedEffectful[ResultT, EventT: Event = Never] = Effectful[ResultT, Effect[Any] | EventT]
"""The generator of a staged handler, `EventT` are the events it publishes."""
type StagedHandler[ResultT, EventT: Event = Never] = Callable[..., StagedEffectful[ResultT, EventT]]
