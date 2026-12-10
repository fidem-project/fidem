from fidem.core import OperationObserver, Step, StepKind
from tests.unit.operation_engine.helpers import MESSAGE_ID


class Clock:
    """`perf_counter` that moves only when the test moves it."""

    def __init__(self) -> None:
        self.now: float = 0.0

    def __call__(self) -> float:
        return self.now


def new_operation(name: str = "transfer", kind: StepKind = StepKind.COMMAND_HANDLER) -> Step:
    return Step(kind=kind, name=name, message_id=MESSAGE_ID, parent=None)


def new_step(parent: Step, kind: StepKind = StepKind.EFFECT, name: str = "get_rate") -> Step:
    return Step(kind=kind, name=name, message_id=MESSAGE_ID, parent=parent)


def run(observer: OperationObserver, operation: Step | None = None, error: BaseException | None = None) -> Step:
    """Starts and finishes an operation without steps inside it."""
    operation = new_operation() if operation is None else operation
    observer.step_started(operation)
    observer.step_finished(operation, error)
    return operation
