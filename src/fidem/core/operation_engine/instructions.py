from abc import ABC, abstractmethod
from collections.abc import Collection
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from fidem.core.effects import Effect, Effectful, EffectId, HandledEffect
from fidem.core.messages import Command, Event, EventHandlerName, Message, MessageId, Query
from fidem.core.operation_engine.model import OperationEngineModel
from fidem.core.transactions import AnyTransaction

__all__ = [
    "CallEffectHandlerInstruction",
    "EffectCall",
    "ExecutionPlan",
    "HandledEffect",
    "Instruction",
    "OperationEngine",
    "RunStepInstruction",
    "RunTransactionInstruction",
    "StepKind",
]


class Instruction[ResultT](Effect[ResultT]):
    pass


type ExecutionPlan[ResultT] = Effectful[ResultT, Instruction[Any]]


@dataclass(frozen=True, slots=True)
class EffectCall:
    """A call of the handler of an effect that a message yielded."""

    message_id: MessageId
    message: Message[Any]
    effect_id: EffectId
    effect: HandledEffect[Any]


@dataclass(frozen=True, slots=True)
class CallEffectHandlerInstruction[ResultT](Instruction[ResultT]):
    call: EffectCall


@dataclass(frozen=True, slots=True)
class RunTransactionInstruction[ResultT](Instruction[ResultT]):
    """Runs the plan in one database transaction and returns its result."""

    transaction: AnyTransaction
    plan: ExecutionPlan[ResultT]


class StepKind(StrEnum):
    # The root steps are the operations.
    COMMAND_HANDLER = "command_handler"
    QUERY_HANDLER = "query_handler"
    EVENT_HANDLER = "event_handler"
    # The steps inside an operation.
    GUARD = "guard"
    MESSAGE_MIDDLEWARE = "message_middleware"
    MESSAGE_HANDLER = "message_handler"
    TRANSACTION = "transaction"
    EFFECT = "effect"
    EFFECT_MIDDLEWARE = "effect_middleware"
    EFFECT_HANDLER = "effect_handler"
    DEPENDENCY_OPEN = "dependency_open"
    DEPENDENCY_CLOSE = "dependency_close"
    EVENT = "event"


@dataclass(frozen=True, slots=True)
class RunStepInstruction[ResultT](Instruction[ResultT]):
    """Runs the plan as a step of the operation and returns its result.

    An error of the plan finishes the step before it reaches the plan around the step.
    """

    kind: StepKind
    name: str
    plan: ExecutionPlan[ResultT]


class OperationEngine(ABC):
    @property
    @abstractmethod
    def model(self) -> OperationEngineModel:
        """The resolved links of the definitions, built once on creation."""
        raise NotImplementedError

    @abstractmethod
    def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        message_id: MessageId,
        inputs: Collection[object] = (),
    ) -> ExecutionPlan[ResultT]:
        """Plans the operation of the command or the query, the guards get the inputs.

        An undeclared message fails on the call, before the plan runs.
        """
        raise NotImplementedError

    @abstractmethod
    def deliver(
        self,
        event: Event,
        handler: EventHandlerName,
        message_id: MessageId,
    ) -> ExecutionPlan[None]:
        """Plans the operation of one handler of the event, an undeclared event or handler fails on the call."""
        raise NotImplementedError
