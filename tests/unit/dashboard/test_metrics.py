import time
from asyncio import CancelledError, create_task, sleep, wait
from pathlib import Path

import pytest

from fidem.core import Step, StepKind
from fidem.ext.dashboard import metrics
from fidem.ext.dashboard.metrics import DURATION_BUCKETS, MetricsCollector
from fidem.ext.dashboard.protocol import Metrics, OperationMetrics
from tests.unit.operation_engine.helpers import MESSAGE_ID

LAST_BUCKET = len(DURATION_BUCKETS)


class Clock:
    """`perf_counter` that moves only when the test moves it."""

    def __init__(self) -> None:
        self.now: float = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(metrics, "perf_counter", clock)
    return clock


def new_operation(name: str = "transfer", kind: StepKind = StepKind.COMMAND_HANDLER) -> Step:
    return Step(kind=kind, name=name, message_id=MESSAGE_ID, parent=None)


def run(
    collector: MetricsCollector,
    operation: Step | None = None,
    error: BaseException | None = None,
) -> None:
    operation = new_operation() if operation is None else operation
    collector.step_started(operation)
    collector.step_finished(operation, error)


def durations(*buckets: int) -> tuple[int, ...]:
    """The durations with one operation in each of the given buckets."""
    counts = [0] * (len(DURATION_BUCKETS) + 1)
    for bucket in buckets:
        counts[bucket] += 1
    return tuple(counts)


def operations(snapshot: Metrics) -> dict[tuple[str, str], OperationMetrics]:
    return {(operation["kind"], operation["name"]): operation for operation in snapshot["operations"]}


class TestCounters:
    def test_counts_operations_by_outcome(self, clock: Clock) -> None:
        collector = MetricsCollector()
        run(collector)
        run(collector, error=ValueError("domain"))
        run(collector, error=CancelledError())
        collector.step_started(new_operation())

        [counters] = next(collector.snapshots())["operations"]

        assert counters == OperationMetrics(
            name="transfer",
            kind="command_handler",
            started=4,
            succeeded=1,
            failed=1,
            cancelled=1,
            durations=durations(0, 0, 0),
        )

    def test_counts_only_operations_and_not_steps_inside_them(self, clock: Clock) -> None:
        collector = MetricsCollector()
        operation = new_operation()
        handler = Step(kind=StepKind.MESSAGE_HANDLER, name="transfer", message_id=MESSAGE_ID, parent=operation)
        collector.step_started(operation)
        collector.step_started(handler)
        collector.step_finished(handler, ValueError("caught"))
        collector.step_finished(operation, None)

        [counters] = next(collector.snapshots())["operations"]

        assert (counters["kind"], counters["started"], counters["succeeded"], counters["failed"]) == (
            "command_handler",
            1,
            1,
            0,
        )

    def test_tells_operations_apart_by_kind(self, clock: Clock) -> None:
        collector = MetricsCollector()
        run(collector, new_operation("order_paid.notify", StepKind.COMMAND_HANDLER))
        run(collector, new_operation("balance", StepKind.QUERY_HANDLER))
        run(collector, new_operation("order_paid.notify", StepKind.EVENT_HANDLER))

        snapshot = next(collector.snapshots())

        assert operations(snapshot).keys() == {
            ("command_handler", "order_paid.notify"),
            ("query_handler", "balance"),
            ("event_handler", "order_paid.notify"),
        }

    @pytest.mark.parametrize(
        ("duration", "bucket"),
        [
            (0.0005, 0),
            (0.001, 0),
            (0.0011, 1),
            (32.768, 15),
            (60.0, 16),
            (61.0, LAST_BUCKET),
        ],
    )
    def test_puts_duration_in_bucket_that_includes_its_bound(self, clock: Clock, duration: float, bucket: int) -> None:
        collector = MetricsCollector()
        operation = new_operation()
        collector.step_started(operation)
        clock.now += duration
        collector.step_finished(operation, None)

        [counters] = next(collector.snapshots())["operations"]

        assert counters["durations"] == durations(bucket)

    def test_measures_concurrent_operations_apart(self, clock: Clock) -> None:
        collector = MetricsCollector()
        first = new_operation()
        second = new_operation()
        collector.step_started(first)
        clock.now += 0.5
        collector.step_started(second)
        clock.now += 0.0005
        collector.step_finished(second, None)
        collector.step_finished(first, None)

        [counters] = next(collector.snapshots())["operations"]

        assert counters["durations"] == durations(0, 9)


class TestSnapshots:
    def test_first_snapshot_is_full(self, clock: Clock) -> None:
        collector = MetricsCollector()
        run(collector)

        snapshot = next(collector.snapshots())

        assert snapshot["full"]
        assert snapshot.get("duration_buckets") == DURATION_BUCKETS
        assert len(DURATION_BUCKETS) == 17
        assert operations(snapshot).keys() == {("command_handler", "transfer")}

    def test_full_snapshot_without_operations_is_empty(self) -> None:
        snapshot = next(MetricsCollector().snapshots())

        assert (snapshot["full"], snapshot["operations"]) == (True, [])

    def test_next_snapshots_carry_only_changed_operations(self, clock: Clock) -> None:
        collector = MetricsCollector()
        run(collector, new_operation("transfer"))
        run(collector, new_operation("deposit"))
        snapshots = collector.snapshots()
        next(snapshots)
        run(collector, new_operation("deposit"))
        run(collector, new_operation("deposit"), ValueError("domain"))

        snapshot = next(snapshots)

        assert "duration_buckets" not in snapshot
        assert not snapshot["full"]
        assert [
            (operation["name"], operation["started"], operation["failed"]) for operation in snapshot["operations"]
        ] == [("deposit", 3, 1)]
        assert next(snapshots)["operations"] == []

    def test_started_operation_is_change(self, clock: Clock) -> None:
        collector = MetricsCollector()
        snapshots = collector.snapshots()
        next(snapshots)
        collector.step_started(new_operation())

        [counters] = next(snapshots)["operations"]

        assert (counters["started"], counters["succeeded"]) == (1, 0)

    def test_new_connection_starts_with_full_snapshot_and_continues_counters(self, clock: Clock) -> None:
        collector = MetricsCollector()
        run(collector)
        first_connection = collector.snapshots()
        next(first_connection)
        next(first_connection)
        run(collector)

        snapshot = next(collector.snapshots())

        assert snapshot["full"]
        assert [operation["started"] for operation in snapshot["operations"]] == [2]

    def test_uptime_grows(self) -> None:
        snapshots = MetricsCollector().snapshots()
        first = next(snapshots)
        time.sleep(0.01)

        assert next(snapshots)["uptime"] > first["uptime"] > 0


class TestProcess:
    @pytest.mark.skipif(not Path("/proc/self/statm").exists(), reason="the resident set size comes from Linux /proc")
    def test_takes_memory_from_proc(self) -> None:
        memory_bytes = next(MetricsCollector().snapshots())["memory_bytes"]

        assert memory_bytes is not None
        assert memory_bytes > 0

    def test_has_no_memory_without_proc(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        monkeypatch.setattr(metrics, "_STATM", tmp_path / "statm")

        assert next(MetricsCollector().snapshots())["memory_bytes"] is None

    def test_cpu_time_grows(self) -> None:
        snapshots = MetricsCollector().snapshots()
        first = next(snapshots)["cpu_seconds"]
        started = time.process_time()
        while time.process_time() == started:
            pass

        assert next(snapshots)["cpu_seconds"] > first

    async def test_reports_lag_of_event_loop_once(self) -> None:
        collector = MetricsCollector()
        watch = create_task(collector.watch_loop_lag())
        snapshots = collector.snapshots()
        await sleep(0)
        # The block outlasts the sleep of the watch, so the watch wakes at least 0.25 s late.
        time.sleep(0.5)  # noqa: ASYNC251 - blocks the event loop on purpose
        await sleep(0.01)
        watch.cancel()
        await wait([watch])

        lags = [next(snapshots)["loop_lag_max"] for _ in range(2)]

        assert lags[0] >= 0.2
        assert lags[1] == 0
