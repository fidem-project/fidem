"""The feed of operations for the dashboard: the running and the last finished operations with their steps."""

from asyncio import CancelledError
from collections import deque
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from operator import attrgetter
from time import perf_counter, time
from typing import Final, override

from fidem.core import OperationObserver, Step, StepKind
from fidem.ext.dashboard import protocol
from fidem.ext.dashboard.manifest import object_path

__all__ = [
    "MAX_ERROR_MESSAGE",
    "MAX_FINISHED_OPERATIONS",
    "MAX_STEPS",
    "OperationFeed",
    "TrackedOperation",
    "describe_error",
    "operation_kind",
]

MAX_FINISHED_OPERATIONS: Final = 200
"""How many finished operations the feed keeps, and the most finished operations one notification of the list carries."""
MAX_STEPS: Final = 1000
"""How many steps the feed keeps of one operation, the operation itself included.

It keeps an operation with a loop of 10 000 effects from eating the memory."""
MAX_ERROR_MESSAGE: Final = 1000
"""How many characters of the text of an error the feed keeps."""


@dataclass(slots=True)
class TrackedOperation:
    """The first operation that starts inside `OperationFeed.track`, both fields are `None` until it starts."""

    id: int | None = None
    """The number of the operation in the feed."""
    message_id: str | None = None


@dataclass(frozen=True, slots=True)
class _Tracking:
    feed: "OperationFeed"
    """The feed that fills the operation: another feed of the same process sees the context too."""
    operation: TrackedOperation


_tracking: Final[ContextVar[_Tracking | None]] = ContextVar("fidem.dashboard.tracking", default=None)


@dataclass(slots=True, kw_only=True)
class _StepRecord:
    index: int
    parent: int | None
    kind: protocol.StepKind
    name: str
    offset: float
    """Seconds from the start of the operation."""
    duration: float | None = None
    error: protocol.StepError | None = None
    changed_at: int
    """The number of the change of the feed that changed the step last."""

    def finish(self, *, offset: float, error: protocol.StepError | None, change: int) -> None:
        self.duration = offset - self.offset
        self.error = error
        self.changed_at = change

    def to_protocol(self) -> protocol.OperationStep:
        return protocol.OperationStep(
            index=self.index,
            parent=self.parent,
            kind=self.kind,
            name=self.name,
            offset=self.offset,
            duration=self.duration,
            error=self.error,
        )


@dataclass(slots=True, kw_only=True)
class _OperationRecord:
    id: int
    message_id: str
    started_at: float
    """Unix seconds."""
    start: float
    """`perf_counter` at the start, the steps count their offsets from it."""
    steps: list[_StepRecord] = field(default_factory=list)
    """The operation itself is the first step."""
    status: protocol.OperationStatus = "running"
    dropped_steps: int = 0
    kind: protocol.OperationKind
    changed_at: int
    """The number of the change of the feed that changed the operation or one of its steps last."""

    @property
    def listed_at(self) -> int:
        """The number of the change that started or finished the operation: the list sends only these changes."""
        return self.steps[0].changed_at

    def summary(self) -> protocol.OperationSummary:
        root = self.steps[0]
        return protocol.OperationSummary(
            id=self.id,
            kind=self.kind,
            name=root.name,
            message_id=self.message_id,
            started_at=self.started_at,
            duration=root.duration,
            status=self.status,
            error_type=None if root.error is None else root.error["type"],
            steps=len(self.steps),
            dropped_steps=self.dropped_steps,
        )

    def full_state(self) -> protocol.Operation:
        return self._state(full=True, since=0)

    def changes(self, since: int) -> protocol.Operation:
        """The summary and the steps that changed after the change `since`."""
        return self._state(full=False, since=since)

    def _state(self, *, full: bool, since: int) -> protocol.Operation:
        return protocol.Operation(
            full=full,
            operation=self.summary(),
            steps=[step.to_protocol() for step in self.steps if step.changed_at > since],
        )


class OperationFeed(OperationObserver):
    """Records the operations it observes with their steps: all the running ones and the last finished ones.

    The subscriptions read the feed through the iterators of `operations` and `operation`.
    """

    def __init__(self) -> None:
        self._changes: int = 0
        """The number of the last change, each recorded start and finish of a step is the next one."""
        self._last_id: int = 0
        self._running: Final[dict[int, _OperationRecord]] = {}
        self._finished: Final[deque[_OperationRecord]] = deque(maxlen=MAX_FINISHED_OPERATIONS)
        self._steps: Final[dict[Step, tuple[_OperationRecord, _StepRecord | None]]] = {}
        """The running steps of the operations the feed saw start, the operations too, `None` for a dropped step."""

    @property
    def _finished_total(self) -> int:
        """All the finished operations, the evicted ones too: the difference tells how many a notification dropped."""
        return self._last_id - len(self._running)

    @override
    def step_started(self, step: Step) -> None:
        self._changes += 1
        if step.parent is None:
            self._start_operation(step)
            return
        entry = self._steps.get(step.parent)
        if entry is None:
            # The feed did not see the start of the operation.
            return
        operation, parent = entry
        operation.changed_at = self._changes
        if parent is None or len(operation.steps) >= MAX_STEPS:
            # The parent is dropped, or the step is past the limit itself.
            operation.dropped_steps += 1
            self._steps[step] = (operation, None)
            return
        record = _StepRecord(
            index=len(operation.steps),
            parent=parent.index,
            kind=_step_kind(step.kind),
            name=step.name,
            offset=perf_counter() - operation.start,
            changed_at=self._changes,
        )
        operation.steps.append(record)
        self._steps[step] = (operation, record)

    @override
    def step_finished(self, step: Step, error: BaseException | None) -> None:
        operation, record = self._steps.pop(step, (None, None))
        if operation is None or record is None:
            # The feed did not see the start of the operation, or the step is dropped.
            return
        self._changes += 1
        record.finish(offset=perf_counter() - operation.start, error=_step_error(error), change=self._changes)
        operation.changed_at = self._changes
        if step.parent is None:
            self._finish_operation(operation, error)

    @contextmanager
    def track(self) -> Generator[TrackedOperation]:
        """Tells the number and the message id of the first operation that starts inside, to the caller of `handle`.

        The environment notifies the observers in the task of the step, so the feed sees the context of the caller.
        A task created inside copies the context, and the operation it starts later does not replace the first one.
        """
        operation = TrackedOperation()
        token = _tracking.set(_Tracking(feed=self, operation=operation))
        try:
            yield operation
        finally:
            _tracking.reset(token)

    def operations(self) -> Iterator[protocol.Operations | None]:
        """The notifications of a subscription to the list, the iterator never ends.

        The first is the full state, the next ones are the changes since the previous one or `None` without them.
        """
        sent_at = self._changes
        finished_total = self._finished_total
        yield protocol.Operations(full=True, operations=_summaries(self._kept()), dropped=0)
        while True:
            changed = [operation for operation in self._kept() if operation.listed_at > sent_at]
            finished = sum(operation.status != "running" for operation in changed)
            dropped = self._finished_total - finished_total - finished
            sent_at = self._changes
            finished_total = self._finished_total
            if changed or dropped:
                yield protocol.Operations(full=False, operations=_summaries(changed), dropped=dropped)
            else:
                yield None

    def operation(self, operation_id: int) -> Iterator[protocol.Operation | None] | None:
        """The notifications of a subscription to an operation, `None` when the feed does not keep the operation.

        The first is the full state, the next ones are the changes since the previous one or `None` without them.
        The iterator ends after the notification with the final status: a finished operation does not change.
        """
        operation = self._running.get(operation_id) or next(
            (finished for finished in self._finished if finished.id == operation_id),
            None,
        )
        return None if operation is None else self._operation_notifications(operation)

    def _operation_notifications(self, operation: _OperationRecord) -> Iterator[protocol.Operation | None]:
        # The iterator holds the record, so the final notification comes even after the operation is evicted.
        sent_at = self._changes
        yield operation.full_state()
        while True:
            if operation.changed_at > sent_at:
                changes = operation.changes(sent_at)
                sent_at = self._changes
                yield changes
            elif operation.status == "running":
                yield None
            else:
                return

    def _start_operation(self, step: Step) -> None:
        self._last_id += 1
        operation = _OperationRecord(
            id=self._last_id,
            message_id=str(step.message_id),
            started_at=time(),
            start=perf_counter(),
            kind=operation_kind(step.kind),
            changed_at=self._changes,
        )
        root = _StepRecord(
            index=0,
            parent=None,
            kind=_step_kind(step.kind),
            name=step.name,
            offset=0.0,
            changed_at=self._changes,
        )
        operation.steps.append(root)
        self._running[operation.id] = operation
        self._steps[step] = (operation, root)
        self._track(operation)

    def _track(self, operation: _OperationRecord) -> None:
        tracking = _tracking.get()
        if tracking is None or tracking.feed is not self or tracking.operation.id is not None:
            return
        tracking.operation.id = operation.id
        tracking.operation.message_id = operation.message_id

    def _finish_operation(self, operation: _OperationRecord, error: BaseException | None) -> None:
        match error:
            case None:
                operation.status = "succeeded"
            case CancelledError():
                operation.status = "cancelled"
            case _:
                operation.status = "failed"
        del self._running[operation.id]
        self._finished.append(operation)

    def _kept(self) -> list[_OperationRecord]:
        """The operations the feed keeps by the order of the starts."""
        return sorted([*self._finished, *self._running.values()], key=attrgetter("id"))


def _summaries(operations: Iterable[_OperationRecord]) -> list[protocol.OperationSummary]:
    return [operation.summary() for operation in operations]


def operation_kind(kind: StepKind) -> protocol.OperationKind:
    """The kind of an operation, a root step."""
    match kind:
        case StepKind.COMMAND_HANDLER | StepKind.QUERY_HANDLER | StepKind.EVENT_HANDLER:
            return kind.value
        case _:
            raise ValueError(f"{kind} is not a kind of operation")


def _step_kind(kind: StepKind) -> protocol.StepKind:
    # The type checker sees the values of `StepKind`, so a new kind fails here until the protocol lists it.
    return kind.value


def _step_error(error: BaseException | None) -> protocol.StepError | None:
    return None if error is None else describe_error(error)


def describe_error(error: BaseException) -> protocol.StepError:
    """The type `module.qualname` and the text cut at 1000 characters, a broken `__str__` gives a placeholder."""
    return protocol.StepError(type=object_path(type(error)), message=_error_message(error))


def _error_message(error: BaseException) -> str:
    try:
        message = str(error)
    except Exception:  # noqa: BLE001 - a broken `__str__` of an error must not keep its step running in the feed
        return "<the text of the error is unavailable: str() failed>"
    if len(message) <= MAX_ERROR_MESSAGE:
        return message
    return f"{message[:MAX_ERROR_MESSAGE]}…"
