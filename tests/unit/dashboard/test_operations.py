from asyncio import CancelledError
from collections.abc import Iterator
from typing import get_args

import pytest

from fidem.core import StepKind
from fidem.ext.dashboard import operations
from fidem.ext.dashboard.operations import (
    MAX_ERROR_MESSAGE,
    MAX_FINISHED_OPERATIONS,
    MAX_STEPS,
    OperationFeed,
    operation_kind,
)
from fidem.ext.dashboard.protocol import (
    Operation,
    Operations,
    OperationStatus,
    StepError,
    StepKind as ProtocolStepKind,
)
from tests.unit.dashboard.steps import Clock, new_operation, new_step, run
from tests.unit.operation_engine.helpers import MESSAGE_ID

STARTED_AT = 1_700_000_000.0


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(operations, "perf_counter", clock)
    monkeypatch.setattr(operations, "time", lambda: STARTED_AT)
    return clock


class DomainError(Exception):
    pass


class BrokenTextError(Exception):
    def __str__(self) -> str:
        raise RuntimeError


def full_list(feed: OperationFeed) -> Operations:
    state = next(feed.operations())
    assert state is not None
    return state


def full_operation(feed: OperationFeed, operation_id: int) -> Operation:
    state = next(subscribe(feed, operation_id))
    assert state is not None
    return state


def subscribe(feed: OperationFeed, operation_id: int) -> Iterator[Operation | None]:
    notifications = feed.operation(operation_id)
    assert notifications is not None
    return notifications


def listed(notification: Operations | None) -> list[tuple[int, OperationStatus]]:
    assert notification is not None
    return [(operation["id"], operation["status"]) for operation in notification["operations"]]


def steps(notification: Operation | None) -> list[tuple[int, int | None, str, str]]:
    assert notification is not None
    return [(step["index"], step["parent"], step["kind"], step["name"]) for step in notification["steps"]]


def test_protocol_lists_values_of_step_kind() -> None:
    assert list(get_args(ProtocolStepKind.__value__)) == [kind.value for kind in StepKind]


def test_step_inside_operation_has_no_kind_of_operation() -> None:
    with pytest.raises(ValueError, match="effect"):
        operation_kind(StepKind.EFFECT)


class TestRecording:
    def test_numbers_operations_from_one_by_order_of_starts(self) -> None:
        feed = OperationFeed()
        first = new_operation("transfer")
        second = new_operation("balance", StepKind.QUERY_HANDLER)
        feed.step_started(first)
        feed.step_started(second)
        feed.step_finished(first, None)

        state = full_list(feed)

        assert [(operation["id"], operation["kind"], operation["name"]) for operation in state["operations"]] == [
            (1, "command_handler", "transfer"),
            (2, "query_handler", "balance"),
        ]

    def test_keeps_running_and_last_finished_operations(self) -> None:
        feed = OperationFeed()
        running = new_operation()
        feed.step_started(running)
        for _ in range(MAX_FINISHED_OPERATIONS + 1):
            run(feed)

        state = full_list(feed)

        assert [operation["id"] for operation in state["operations"]] == [1, *range(3, MAX_FINISHED_OPERATIONS + 3)]
        assert (state["full"], state["dropped"]) == (True, 0)

    def test_records_summary_of_operation(self, clock: Clock) -> None:
        feed = OperationFeed()
        operation = new_operation()
        feed.step_started(operation)
        clock.now += 0.25
        feed.step_finished(operation, None)

        [summary] = full_list(feed)["operations"]

        assert summary == {
            "id": 1,
            "kind": "command_handler",
            "name": "transfer",
            "message_id": MESSAGE_ID,
            "started_at": STARTED_AT,
            "duration": 0.25,
            "status": "succeeded",
            "error_type": None,
            "steps": 1,
            "dropped_steps": 0,
        }

    def test_records_tree_of_steps_with_offsets_from_start_of_operation(self, clock: Clock) -> None:
        feed = OperationFeed()
        clock.now = 10.0
        operation = new_operation()
        feed.step_started(operation)
        handler = new_step(operation, StepKind.MESSAGE_HANDLER, "transfer")
        feed.step_started(handler)
        clock.now += 1.0
        effect = new_step(handler)
        feed.step_started(effect)
        clock.now += 0.5
        feed.step_finished(effect, None)
        event = new_step(handler, StepKind.EVENT, "transferred")
        feed.step_started(event)

        state = full_operation(feed, 1)

        assert steps(state) == [
            (0, None, "command_handler", "transfer"),
            (1, 0, "message_handler", "transfer"),
            (2, 1, "effect", "get_rate"),
            (3, 1, "event", "transferred"),
        ]
        assert [(step["offset"], step["duration"]) for step in state["steps"]] == [
            (0.0, None),
            (0.0, None),
            (1.0, 0.5),
            (1.5, None),
        ]

    def test_skips_operation_it_did_not_see_start(self) -> None:
        feed = OperationFeed()
        operation = new_operation()
        effect = new_step(operation)
        feed.step_started(effect)
        feed.step_finished(effect, None)
        feed.step_finished(operation, None)

        assert full_list(feed)["operations"] == []

    def test_drops_steps_past_limit(self) -> None:
        feed = OperationFeed()
        operation = new_operation()
        feed.step_started(operation)
        recorded = new_step(operation)
        feed.step_started(recorded)
        for _ in range(MAX_STEPS - 2):
            run_step = new_step(operation)
            feed.step_started(run_step)
            feed.step_finished(run_step, None)
        dropped = new_step(recorded)
        feed.step_started(dropped)
        feed.step_started(new_step(dropped))
        feed.step_finished(recorded, DomainError("late"))

        state = full_operation(feed, 1)

        assert (state["operation"]["steps"], state["operation"]["dropped_steps"]) == (MAX_STEPS, 2)
        assert state["steps"][1]["error"] is not None

    def test_records_error_of_step_and_of_operation(self) -> None:
        feed = OperationFeed()
        operation = new_operation()
        feed.step_started(operation)
        effect = new_step(operation)
        feed.step_started(effect)
        feed.step_finished(effect, DomainError("no rate"))
        feed.step_finished(operation, ValueError("bad amount"))

        state = full_operation(feed, 1)

        assert [step["error"] for step in state["steps"]] == [
            StepError(type="ValueError", message="bad amount"),
            StepError(type=f"{__name__}.DomainError", message="no rate"),
        ]
        assert (state["operation"]["status"], state["operation"]["error_type"]) == ("failed", "ValueError")

    @pytest.mark.parametrize(
        ("error", "status", "error_type"),
        [
            (None, "succeeded", None),
            (DomainError(), "failed", f"{__name__}.DomainError"),
            (CancelledError(), "cancelled", "asyncio.exceptions.CancelledError"),
        ],
    )
    def test_records_status_of_operation(
        self,
        error: BaseException | None,
        status: OperationStatus,
        error_type: str | None,
    ) -> None:
        feed = OperationFeed()
        run(feed, error=error)

        [summary] = full_list(feed)["operations"]

        assert (summary["status"], summary["error_type"]) == (status, error_type)

    def test_cuts_long_text_of_error(self) -> None:
        feed = OperationFeed()
        run(feed, error=ValueError("x" * (MAX_ERROR_MESSAGE + 1)))

        [root] = full_operation(feed, 1)["steps"]

        assert root["error"] == StepError(type="ValueError", message="x" * MAX_ERROR_MESSAGE + "…")

    def test_keeps_text_of_error_at_limit(self) -> None:
        feed = OperationFeed()
        run(feed, error=ValueError("x" * MAX_ERROR_MESSAGE))

        [root] = full_operation(feed, 1)["steps"]

        assert root["error"] == StepError(type="ValueError", message="x" * MAX_ERROR_MESSAGE)

    def test_finishes_step_whose_error_has_no_text(self) -> None:
        feed = OperationFeed()
        run(feed, error=BrokenTextError())

        [root] = full_operation(feed, 1)["steps"]

        assert root["error"] is not None
        assert root["error"]["message"] == "<the text of the error is unavailable: str() failed>"
        assert root["duration"] is not None


class TestListSubscription:
    def test_sends_nothing_without_changes(self) -> None:
        feed = OperationFeed()
        run(feed)
        notifications = feed.operations()
        next(notifications)

        assert next(notifications) is None

    def test_sends_started_and_finished_operations_since_previous_notification(self) -> None:
        feed = OperationFeed()
        long = new_operation("long")
        feed.step_started(long)
        finishing = new_operation("finishing")
        feed.step_started(finishing)
        notifications = feed.operations()
        next(notifications)
        feed.step_finished(finishing, None)
        feed.step_started(new_operation("started"))
        run(feed, new_operation("quick"))
        # A step inside a running operation is no change of the list.
        feed.step_started(new_step(long))

        changes = next(notifications)

        assert changes is not None
        assert listed(changes) == [(2, "succeeded"), (3, "running"), (4, "succeeded")]
        assert (changes["full"], changes["dropped"]) == (False, 0)
        assert next(notifications) is None

    def test_counts_finished_operations_past_limit_as_dropped(self) -> None:
        feed = OperationFeed()
        notifications = feed.operations()
        next(notifications)
        for _ in range(MAX_FINISHED_OPERATIONS + 3):
            run(feed)

        changes = next(notifications)

        assert changes is not None
        assert len(changes["operations"]) == MAX_FINISHED_OPERATIONS
        assert changes["dropped"] == 3

    def test_full_state_is_no_change(self) -> None:
        feed = OperationFeed()
        run(feed)
        notifications = feed.operations()

        assert listed(next(notifications)) == [(1, "succeeded")]
        assert next(notifications) is None


class TestOperationSubscription:
    def test_does_not_subscribe_to_unknown_operation(self) -> None:
        feed = OperationFeed()
        run(feed)

        assert feed.operation(2) is None

    def test_sends_changed_steps_then_final_status_and_ends(self) -> None:
        feed = OperationFeed()
        operation = new_operation()
        feed.step_started(operation)
        first = new_step(operation, name="first")
        feed.step_started(first)
        notifications = subscribe(feed, 1)
        full = next(notifications)
        quiet = next(notifications)
        second = new_step(operation, name="second")
        feed.step_started(second)
        changes = next(notifications)
        feed.step_finished(second, None)
        feed.step_finished(first, None)
        feed.step_finished(operation, None)
        final = next(notifications)

        assert full is not None
        assert (full["full"], steps(full)) == (
            True,
            [(0, None, "command_handler", "transfer"), (1, 0, "effect", "first")],
        )
        assert quiet is None
        assert changes is not None
        assert (changes["full"], changes["operation"]["steps"]) == (False, 3)
        assert steps(changes) == [(2, 0, "effect", "second")]
        assert final is not None
        assert final["operation"]["status"] == "succeeded"
        assert steps(final) == [
            (0, None, "command_handler", "transfer"),
            (1, 0, "effect", "first"),
            (2, 0, "effect", "second"),
        ]
        assert next(notifications, "ended") == "ended"

    def test_finished_operation_sends_only_final_state(self) -> None:
        feed = OperationFeed()
        run(feed)
        notifications = subscribe(feed, 1)

        final = next(notifications)

        assert final is not None
        assert (final["full"], final["operation"]["status"]) == (True, "succeeded")
        assert next(notifications, "ended") == "ended"

    def test_sends_final_state_of_evicted_operation(self) -> None:
        feed = OperationFeed()
        operation = new_operation()
        feed.step_started(operation)
        notifications = subscribe(feed, 1)
        next(notifications)
        feed.step_finished(operation, None)
        for _ in range(MAX_FINISHED_OPERATIONS):
            run(feed)

        final = next(notifications)

        assert feed.operation(1) is None
        assert final is not None
        assert final["operation"]["status"] == "succeeded"


class TestTracking:
    def test_tells_first_operation_started_inside(self) -> None:
        feed = OperationFeed()
        run(feed)

        with feed.track() as tracked:
            run(feed)
            run(feed)

        assert (tracked.id, tracked.message_id) == (2, str(MESSAGE_ID))

    def test_is_empty_without_operation(self) -> None:
        feed = OperationFeed()

        with feed.track() as tracked:
            pass
        run(feed)

        assert (tracked.id, tracked.message_id) == (None, None)

    def test_ignores_operation_of_other_feed(self) -> None:
        feed = OperationFeed()
        other = OperationFeed()

        with feed.track() as tracked:
            run(other)

        assert tracked.id is None

    def test_tracks_nested_blocks_apart(self) -> None:
        feed = OperationFeed()

        with feed.track() as outer:
            with feed.track() as inner:
                run(feed)
            run(feed)

        assert (outer.id, inner.id) == (2, 1)
