from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from unittest.mock import Mock

from fidem.core.di.core import DependencyKey
from fidem.core.effects import EffectId
from fidem.core.environment import Environment
from fidem.core.messages import MessageId
from fidem.core.operation_engine.instructions import (
    CallEffectHandlerInstruction,
    EffectCall,
    ExecutionPlan,
    HandledEffect,
    OperationEngine,
)
from tests.effects import TestInternalEffect
from tests.messages import TestCommand

ENVIRONMENT_KEY = DependencyKey(name="environment", type=Environment)
"""The builtin dependency of services."""


class Resource:
    pass


@dataclass(frozen=True, slots=True)
class Config:
    value: str


def make_operation_engine_mock(
    execution_plan: Callable[..., ExecutionPlan[Any]] | None = None,
    deliver_plan: Callable[..., ExecutionPlan[None]] | None = None,
) -> Mock:
    operation_engine_mock = Mock(spec=OperationEngine)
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
