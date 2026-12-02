"""Checks that the types of handlers reject events they do not declare.

basedpyright checks this module in `make lint`, pytest does not run it. Each ignore marks an error the types have to
report: once a type lets the wrong code through, the ignore becomes unnecessary and fails the lint.
"""

from fidem.core.messages import AtomicEffectful, Event, StagedEffectful
from fidem.core.transactions import WriteTransaction, WriteTransactionEffect, WriteTransactionEffectful
from tests.effects import TestControlEffect, TestDatabaseWriteEffect
from tests.messages import OtherEvent, TestEvent
from tests.transactions import write_transaction


@WriteTransaction
def save_publishing_other_event() -> WriteTransactionEffectful[None, OtherEvent]:
    yield from TestDatabaseWriteEffect()
    yield from OtherEvent()


def staged_handler_publishes_undeclared_event() -> StagedEffectful[None, TestEvent]:
    yield from OtherEvent()  # pyright: ignore[reportReturnType] - the event is not declared


def staged_handler_without_events_publishes_event() -> StagedEffectful[None]:
    yield from TestEvent()  # pyright: ignore[reportReturnType] - the handler declares no events


def staged_handler_calls_transaction_with_undeclared_event() -> StagedEffectful[None, TestEvent]:
    yield from save_publishing_other_event()  # pyright: ignore[reportReturnType] - the event is not declared


def staged_handler_yields_control_effect() -> StagedEffectful[None]:
    yield from TestControlEffect()  # pyright: ignore[reportReturnType] - the engine does not run it in a handler


def atomic_handler_returns_transaction_with_undeclared_event() -> AtomicEffectful[None, TestEvent]:
    yield from ()
    return save_publishing_other_event()  # pyright: ignore[reportReturnType] - the event is not declared


def plain_atomic_handler_returns_transaction_with_undeclared_event() -> WriteTransactionEffect[None, TestEvent]:
    return save_publishing_other_event()  # pyright: ignore[reportReturnType] - the event is not declared


def staged_handler_calls_transaction_without_events() -> StagedEffectful[None, TestEvent]:
    yield from write_transaction()


def staged_handler_calls_transaction_with_some_of_its_events() -> StagedEffectful[None, TestEvent | OtherEvent]:
    yield from TestEvent()
    yield from save_publishing_other_event()


def staged_handler_publishes_subclass_of_declared_event() -> StagedEffectful[None, Event]:
    yield from TestEvent()
    yield from save_publishing_other_event()
