from collections.abc import Callable
from inspect import isgeneratorfunction

from fidem.core.errors import Error

__all__ = [
    "UnsupportedFunctionError",
    "check_generator_function",
    "full_name",
]


class UnsupportedFunctionError(Error):
    def __init__(self, function: Callable[..., object]) -> None:
        super().__init__(function)


def check_generator_function(function: Callable[..., object]) -> None:
    if not isgeneratorfunction(function):
        raise UnsupportedFunctionError(function)


def full_name(declared: Callable[..., object]) -> str:
    """`module.qualname` of a function or a class, unique without registering them."""
    return f"{declared.__module__}.{declared.__qualname__}"
