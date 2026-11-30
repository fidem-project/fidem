from asyncio import AbstractEventLoop, Task, get_running_loop
from collections.abc import Callable, MutableMapping
from logging import getLogger
from signal import SIG_DFL, SIGINT, SIGTERM, Signals, getsignal, signal
from types import FrameType, TracebackType
from typing import Any, Final, Self

__all__ = [
    "StopSignals",
]

_logger = getLogger("fidem")

_STOP_SIGNALS: Final = (SIGINT, SIGTERM)
"""`docker stop` and systemd send SIGTERM, Ctrl+C sends SIGINT."""

type _Handler = Callable[[int, FrameType | None], object] | int | None
"""What `signal.getsignal` returns: a function, `SIG_DFL`, `SIG_IGN` or `None`."""


class StopSignals:
    """Cancels the task on each SIGINT or SIGTERM while entered and restores the previous handlers on exit.

    The handlers are set with `signal.signal` rather than with the loop, so the previous ones come back as they were,
    including the handler of Ctrl+C that `asyncio.run` sets. It also works on Windows, where the loop sets no handlers.
    """

    def __init__(self, task: Task[Any]) -> None:
        self.received: int = 0
        """Signals that have cancelled the task, the task undoes as many cancellations to stop without an error."""
        self._task: Final = task
        self._loop: Final[AbstractEventLoop] = get_running_loop()
        self._previous: Final[MutableMapping[Signals, _Handler]] = {}
        self._entered: bool = False

    def __enter__(self) -> Self:
        for stop_signal in _STOP_SIGNALS:
            self._previous[stop_signal] = getsignal(stop_signal)
            signal(stop_signal, self._on_signal)
        self._entered = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._entered = False
        for stop_signal, handler in self._previous.items():
            # `None` means a handler that Python did not set, it cannot be set back.
            signal(stop_signal, SIG_DFL if handler is None else handler)

    def _on_signal(self, signum: int, _frame: FrameType | None) -> None:
        # The handler interrupts the loop at any point, so it only schedules the stop.
        self._loop.call_soon_threadsafe(self._stop, Signals(signum))

    def _stop(self, stop_signal: Signals) -> None:
        if not self._entered:
            return  # The signal came just before the exit, the task does something else by now.
        self.received += 1
        if self.received == 1:
            _logger.info("Received %s, stopping", stop_signal.name)
        else:
            _logger.warning("Received %s during the stop, cancelling running operations", stop_signal.name)
        self._task.cancel()
