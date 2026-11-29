from examples import webapp
from examples.webapp.postgres import pool
from examples.webapp.settings import Settings
from fidem import Definition, Fidem, instance
from fidem.ext.asyncpg import AsyncpgDatabase
from fidem.ext.pydantic import PydanticSerializer

__all__ = [
    "create_fidem",
]


def create_fidem(settings: Settings, outbox: Definition) -> Fidem:
    """The web process writes events with `outbox.writer`, the worker dispatches them with the whole outbox."""
    return Fidem(
        modules=[webapp],
        definitions=[
            instance(settings),
            AsyncpgDatabase(pool),
            # The outbox stores events as JSON, so the driver needs a serializer.
            instance(PydanticSerializer()),
            outbox,
        ],
    )
