from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Any
from unittest.mock import Mock

from fidem.core.di.core import DependencyKey
from fidem.core.effects import EffectId
from fidem.core.environment import Environment
from fidem.core.guards import GuardDef, GuardInputDef
from fidem.core.messages import MessageId, QueryEffectful, StagedEffectful, StagedHandler
from fidem.core.operation_engine.definitions import EventDef, QueryDef, StagedCommandDef, StagedEventHandlerDef
from fidem.core.operation_engine.engine import OperationEngineImpl
from fidem.core.operation_engine.instructions import (
    CallEffectHandlerInstruction,
    EffectCall,
    ExecutionPlan,
    HandledEffect,
    OperationEngine,
)
from tests.effects import TestInternalEffect
from tests.messages import TestCommand, TestEvent, TestQuery

ENVIRONMENT_KEY = DependencyKey(name="environment", type=Environment)
"""The builtin dependency of services."""


class Resource:
    pass


@dataclass(frozen=True, slots=True)
class Config:
    value: str


def handle_command() -> StagedEffectful[str]:
    return "result"
    yield  # pyright: ignore[reportUnreachable] - makes the handler a generator


def handle_query() -> QueryEffectful[str]:
    return "result"
    yield  # pyright: ignore[reportUnreachable] - makes the handler a generator


def handle_event() -> StagedEffectful[None]:
    return None
    yield  # pyright: ignore[reportUnreachable] - makes the handler a generator


def make_operation_engine(
    command_handler: StagedHandler[str] = handle_command,
    guard_defs: Collection[GuardDef[Any] | GuardInputDef[Any]] = (),
) -> OperationEngineImpl:
    """An engine of the test command, the test query and the handler `handler` of the test event."""
    return OperationEngineImpl(
        command_defs=[StagedCommandDef(name="test_command", message_type=TestCommand, handler=command_handler)],
        query_defs=[QueryDef(name="test_query", message_type=TestQuery, handler=handle_query)],
        event_defs=[
            EventDef(
                name="test_event",
                event_type=TestEvent,
                handler_defs=[StagedEventHandlerDef(name="handler", handler=handle_event)],
            ),
        ],
        guard_defs=guard_defs,
    )


def make_operation_engine_mock(
    execution_plan: Callable[..., ExecutionPlan[Any]] | None = None,
    deliver_plan: Callable[..., ExecutionPlan[None]] | None = None,
) -> Mock:
    operation_engine_mock = Mock(spec=OperationEngine)
    # The environment finds the names of operations in the model.
    operation_engine_mock.model = make_operation_engine().model
    operation_engine_mock.handle.side_effect = execution_plan
    operation_engine_mock.deliver.side_effect = deliver_plan
    return operation_engine_mock


def make_instruction(
    effect: HandledEffect[str] | None = None,
    effect_id: str = "test_effect_id",
) -> CallEffectHandlerInstruction[str]:
    effect_call = EffectCall(
        message_id=MessageId("test_message_id"),
        message=TestCommand(),
        effect_id=EffectId(effect_id),
        effect=TestInternalEffect() if effect is None else effect,
    )
    return CallEffectHandlerInstruction(call=effect_call)


def make_failing_handler(error: Exception) -> Callable[..., Any]:
    async def handler(effect: TestInternalEffect) -> str:
        raise error

    return handler
