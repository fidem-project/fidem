from typing import Final

from examples import webapp
from examples.webapp.postgres import pool
from examples.webapp.settings import Settings
from fidem import Definition, Fidem, instance
from fidem.ext.asyncpg import AsyncpgDatabase
from fidem.ext.dashboard.agent import DashboardAgent
from fidem.ext.pydantic import PydanticSerializer

__all__ = [
    "create_fidem",
]

_VERSION: Final = "1.0.0"


def create_fidem(settings: Settings, outbox: Definition, role: str) -> Fidem:
    """The web process writes events with `outbox.writer`, the worker dispatches them with the whole outbox."""
    definitions: list[Definition] = [
        instance(settings),
        AsyncpgDatabase(pool),
        # The outbox stores events as JSON and the dashboard shows their schemas, so both need a serializer.
        instance(PydanticSerializer()),
        outbox,
    ]
    if settings.dashboard_url is not None:
        definitions.append(
            DashboardAgent(
                url=settings.dashboard_url,
                token=settings.dashboard_token,
                allow_execute=settings.dashboard_allow_execute,
            ),
        )
    return Fidem(name="wallets", version=_VERSION, role=role, modules=[webapp], definitions=definitions)
