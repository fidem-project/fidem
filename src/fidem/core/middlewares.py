"""Middlewares of messages and of effects are declared and checked alike."""

from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from typing import Any

from fidem.core._validation import check_unique
from fidem.core.errors import Error

__all__ = [
    "DuplicateMiddlewareDefError",
    "MiddlewareDef",
    "MiddlewareName",
    "check_middleware_defs",
    "select_middleware_defs",
]

type MiddlewareName = str


@dataclass(frozen=True, slots=True)
class MiddlewareDef[MiddlewareT: Callable[..., object]]:
    name: MiddlewareName
    """A name unique among the middlewares of one list, the effect ids of a message middleware depend on it."""
    middleware: MiddlewareT


class DuplicateMiddlewareDefError(Error):
    """Middlewares of one list have the same name."""

    def __init__(self, middleware_defs: Collection[MiddlewareDef[Any]]) -> None:
        super().__init__(middleware_defs)


def check_middleware_defs(middleware_defs: Collection[MiddlewareDef[Any]]) -> None:
    check_unique(middleware_defs, lambda middleware_def: middleware_def.name, DuplicateMiddlewareDefError)


def select_middleware_defs[MiddlewareT: Callable[..., object]](
    own_defs: Sequence[MiddlewareDef[MiddlewareT]] | None,
    default_defs: Sequence[MiddlewareDef[MiddlewareT]],
) -> Sequence[MiddlewareDef[MiddlewareT]]:
    """The own middlewares of a handler replace the default ones, `None` keeps them."""
    if own_defs is None:
        return default_defs
    check_middleware_defs(own_defs)
    return own_defs
