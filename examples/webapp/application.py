from typing import Final

from examples import webapp
from examples.webapp.postgres import pool
from examples.webapp.settings import Settings
from fidem import Definition, Fidem, instance
from fidem.ext.asyncpg import AsyncpgDatabase
from fidem.ext.pydantic import PydanticSerializer

__all__ = [
    "create_fidem",
]

_VERSION: Final = "1.0.0"


def create_fidem(settings: Settings, outbox: Definition, role: str) -> Fidem:
    """The web process writes events with `outbox.writer`, the worker dispatches them with the whole outbox."""
    return Fidem(
        name="wallets",
        version=_VERSION,
        role=role,
        modules=[webapp],
        definitions=[
            instance(settings),
            AsyncpgDatabase(pool),
            # The outbox stores events as JSON, so the driver needs a serializer.
            instance(PydanticSerializer()),
            outbox,
        ],
    )
