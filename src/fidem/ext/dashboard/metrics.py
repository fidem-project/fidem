"""The load of the process for the dashboard: counters of the operations, CPU, memory and the lag of the event loop."""

from asyncio import CancelledError, sleep
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from mmap import PAGESIZE
from pathlib import Path
from time import monotonic, perf_counter, process_time
from typing import Final, override

from fidem.core import OperationObserver, Step, StepKind
from fidem.ext.dashboard import protocol

__all__ = [
    "DURATION_BUCKETS",
    "MetricsCollector",
]

DURATION_BUCKETS: Final[Sequence[float]] = (*(2**power / 1000 for power in range(16)), 60.0)
"""The upper bounds of the buckets of durations in seconds: from 1 ms doubling to 32.768 s, then 60 s.

The bounds are uniform on the log scale, so a percentile is off by at most twice everywhere. The bucket past the last
bound holds the longer operations."""

_LOOP_LAG_PERIOD: Final = 0.25
"""How long the watch of the event loop sleeps between the measurements, in seconds."""
_STATM: Final = Path("/proc/self/statm")
"""Linux gives the resident set size in pages as the second field."""

type _OperationKey = tuple[protocol.OperationKind, str]
"""The name alone is ambiguous: a command may be named like a handler of an event, `event.handler`."""

_OPERATION_KINDS: Final[Mapping[StepKind, protocol.OperationKind]] = {
    StepKind.COMMAND_HANDLER: "command_handler",
    StepKind.QUERY_HANDLER: "query_handler",
    StepKind.EVENT_HANDLER: "event_handler",
}
"""The kinds of the root steps, the operations."""


def _no_durations() -> list[int]:
    return [0] * (len(DURATION_BUCKETS) + 1)


@dataclass(slots=True, kw_only=True)
class _Counters:
    started: int = 0
    succeeded: int = 0
    failed: int = 0
    cancelled: int = 0
    durations: list[int] = field(default_factory=_no_durations)

    @property
    def changes(self) -> int:
        """Grows with each start and finish, a connection compares it with the value it sent last."""
        return self.started + self.succeeded + self.failed + self.cancelled


class MetricsCollector(OperationObserver):
    """Counts the load of the process from its creation: the operations it observes, CPU, memory and the event loop.

    The counters only grow, so the snapshots of every connection of the agent continue them.
    """

    def __init__(self) -> None:
        self._created_at: Final[float] = monotonic()
        self._operations: Final[defaultdict[_OperationKey, _Counters]] = defaultdict(_Counters)
        self._starts: Final[dict[Step, float]] = {}
        self._loop_lag_max: float = 0.0

    @override
    def step_started(self, step: Step) -> None:
        key = _operation_key(step)
        if key is None:
            return
        self._operations[key].started += 1
        self._starts[step] = perf_counter()

    @override
    def step_finished(self, step: Step, error: BaseException | None) -> None:
        key = _operation_key(step)
        if key is None:
            return
        duration = perf_counter() - self._starts.pop(step)
        counters = self._operations[key]
        match error:
            case None:
                counters.succeeded += 1
            case CancelledError():
                counters.cancelled += 1
            case _:
                counters.failed += 1
        # A bucket includes its bound, and a duration past the last bound goes to the last bucket.
        counters.durations[bisect_left(DURATION_BUCKETS, duration)] += 1

    async def watch_loop_lag(self) -> None:
        """Measures how late the event loop wakes a sleeping task, until cancelled."""
        while True:
            wake_at = monotonic() + _LOOP_LAG_PERIOD
            await sleep(_LOOP_LAG_PERIOD)
            self._loop_lag_max = max(self._loop_lag_max, monotonic() - wake_at)

    def snapshots(self) -> Iterator[protocol.Metrics]:
        """The snapshots of one connection: the first is full, the next carry the operations changed since the last.

        Each snapshot restarts the maximum of the lag of the event loop.
        """
        sent: dict[_OperationKey, int] = {}
        full = True
        while True:
            operations: list[protocol.OperationMetrics] = []
            for key, counters in self._operations.items():
                if sent.get(key) != counters.changes:
                    operations.append(_operation_metrics(key, counters))
                    sent[key] = counters.changes
            loop_lag_max = self._loop_lag_max
            self._loop_lag_max = 0.0
            metrics = protocol.Metrics(
                uptime=monotonic() - self._created_at,
                full=full,
                operations=operations,
                loop_lag_max=loop_lag_max,
                cpu_seconds=process_time(),
                memory_bytes=_memory_bytes(),
            )
            if full:
                metrics["duration_buckets"] = DURATION_BUCKETS
            yield metrics
            full = False


def _operation_key(step: Step) -> _OperationKey | None:
    """The key of the counters of an operation, `None` for the steps inside it: only the operations are counted."""
    if step.parent is not None:
        return None
    return _OPERATION_KINDS[step.kind], step.name


def _operation_metrics(key: _OperationKey, counters: _Counters) -> protocol.OperationMetrics:
    kind, name = key
    return protocol.OperationMetrics(
        name=name,
        kind=kind,
        started=counters.started,
        succeeded=counters.succeeded,
        failed=counters.failed,
        cancelled=counters.cancelled,
        durations=tuple(counters.durations),
    )


def _memory_bytes() -> int | None:
    try:
        statm = _STATM.read_text(encoding="ascii")
    except FileNotFoundError:
        return None
    return int(statm.split()[1]) * PAGESIZE
