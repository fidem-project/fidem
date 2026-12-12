"""Declarations that several tests of the dashboard share."""

from asyncio import Event
from dataclasses import dataclass

from fidem import ExternalReadEffect, Query, QueryEffectful, effect, effect_handler, query, query_handler


@query("ping")
@dataclass(frozen=True, slots=True)
class Ping(Query[str]):
    pass


@query_handler
def ping(query: Ping) -> str:
    return "pong"


@effect("hold")
@dataclass(frozen=True, slots=True)
class Hold(ExternalReadEffect[str]):
    pass


@effect_handler
async def hold(release: Event, effect: Hold) -> str:
    await release.wait()
    return "released"


@query("wait")
@dataclass(frozen=True, slots=True)
class Wait(Query[str]):
    """Runs until the test sets the event of the application."""


@query_handler
def wait_for_release(query: Wait) -> QueryEffectful[str]:
    return (yield Hold())


class Opaque:
    """Pydantic builds no codec and no schema of a plain class."""


@dataclass(frozen=True, slots=True)
class GenericQuery[ResultT](Query[ResultT]):
    pass


@query("generic")
@dataclass(frozen=True, slots=True)
class Unfixed(GenericQuery):  # pyright: ignore[reportMissingTypeArgument] - the result stays a type variable
    pass


@query_handler
def unfixed(query: Unfixed) -> int:
    return 0
