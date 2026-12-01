"""Ids of messages and effects.

Each derived id is a UUID of version 5 of its parent id and a name (RFC 9562). The standard fixes the hash, so the
ids of an operation do not change with the version of Python. The parent takes 16 bytes, so different pairs of a
parent and a name never give the same input of the hash.
"""

from itertools import count
from typing import Final
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from fidem.core.effects import EffectId
from fidem.core.messages import EventHandlerName, MessageId

__all__ = [
    "HANDLER_STREAM",
    "EffectIdStream",
    "delivery_message_id",
    "guard_stream",
    "message_id_from_key",
    "middleware_stream",
    "new_message_id",
    "parse_message_id",
]

_CLIENT_KEY_NAMESPACE: Final = uuid5(NAMESPACE_URL, "Mariia")
"""The parent of the message ids derived from client keys, a change of it changes the ids of all operations."""

HANDLER_STREAM: Final = "handler"
"""The stream of the handler effects. The names of the other streams have a prefix, so no name clashes with it."""


def new_message_id() -> MessageId:
    """A random message id for an operation without a client key."""
    return MessageId(str(uuid4()))


def message_id_from_key(key: str) -> MessageId:
    """The message id of the client key.

    The key is a seed rather than the id itself, so a client cannot send a key that is an internal id of fidem.
    """
    if not key:
        # All operations with an empty key would share one message id.
        raise ValueError("The client key of a message id is empty")
    return MessageId(str(uuid5(_CLIENT_KEY_NAMESPACE, key)))


def delivery_message_id(event_id: EffectId, handler: EventHandlerName) -> MessageId:
    """The message id of the operation of the event handler, which also identifies the delivery."""
    return MessageId(str(uuid5(UUID(event_id), handler)))


def parse_message_id(message_id: MessageId) -> UUID:
    """The UUID of the message id, the parent of the ids of the effects of its operation."""
    try:
        return UUID(message_id)
    except ValueError:
        raise ValueError(f"Message id {message_id!r} is not a UUID") from None


def guard_stream(name: str, value_type: object) -> str:
    """The stream of the effects of the guard of the value with the name and the type."""
    type_name = (
        f"{value_type.__module__}.{value_type.__qualname__}" if isinstance(value_type, type) else repr(value_type)
    )
    return f"guard:{name}:{type_name}"


def middleware_stream(name: str) -> str:
    """The stream of the effects of the middleware with the name."""
    return f"middleware:{name}"


class EffectIdStream:
    """Derives the ids of the effects of a stream: the stream id from the message id and the name of the stream,
    the id of the n-th effect from the stream id and n.
    """

    def __init__(self, message_id: UUID, name: str) -> None:
        self._stream_id: Final = uuid5(message_id, name)
        self._positions: Final = count()

    def __call__(self) -> EffectId:
        return EffectId(str(uuid5(self._stream_id, str(next(self._positions)))))
