from collections.abc import Callable, Collection, MutableSequence, Sequence
from dataclasses import replace
from typing import Any, override
from unittest.mock import ANY

from fidem.core.effects import Effect, Effectful
from fidem.core.guards import GuardDef, GuardInputDef
from fidem.core.messages import Command, Event, EventHandlerName, Message, MessageId, Query, StagedHandler
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.definitions import (
    AtomicCommandDef,
    EventDef,
    MessageMiddleware,
    QueryDef,
    StagedCommandDef,
)
from fidem.core.operation_engine.engine import OperationEngineImpl
from fidem.core.operation_engine.instructions import (
    CallEffectHandlerInstruction,
    EffectCall,
    ExecutionPlan,
    HandledEffect,
    Instruction,
    RunStepInstruction,
    RunTransactionInstruction,
)
from fidem.core.testing import YieldStep, assert_generator
from fidem.core.transactions import AnyTransaction
from tests.effects import TestDatabaseWriteEffect, TestExternalReadEffect, TestInternalEffect
from tests.messages import TestCommand, TestQuery


class EngineWithoutSteps(OperationEngineImpl):
    """Runs the plan of each step in place, like an environment without observers, so a test sees the bare effects.

    The tree of the steps is checked by the tests of the environment.
    """

    @override
    def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        message_id: MessageId,
        inputs: Collection[object] = (),
    ) -> ExecutionPlan[ResultT]:
        return run_steps_in_place(super().handle(message, message_id, inputs))

    @override
    def deliver(self, event: Event, handler: EventHandlerName, message_id: MessageId) -> ExecutionPlan[None]:
        return run_steps_in_place(super().deliver(event, handler, message_id))


def run_steps_in_place[ResultT](execution_plan: ExecutionPlan[ResultT]) -> ExecutionPlan[ResultT]:
    try:
        instruction = execution_plan.send(None)
        while True:
            try:
                result = yield from _run_in_place(instruction)
            except Exception as exc:  # noqa: BLE001 - the plan decides how to handle the error
                instruction = execution_plan.throw(exc)
            else:
                instruction = execution_plan.send(result)
    except StopIteration as exc:
        return exc.value
    finally:
        execution_plan.close()


def _run_in_place(instruction: Instruction[Any]) -> ExecutionPlan[Any]:
    match instruction:
        case RunStepInstruction(plan=plan):
            return (yield from run_steps_in_place(plan))
        case RunTransactionInstruction(plan=plan):
            return (yield replace(instruction, plan=run_steps_in_place(plan)))
        case _:
            return (yield instruction)


class Service:
    pass


class OtherService:
    pass


def collect_effects(execution_plan: ExecutionPlan[Any]) -> Sequence[CallEffectHandlerInstruction[Any]]:
    instructions: MutableSequence[CallEffectHandlerInstruction[Any]] = []
    run_plan(execution_plan, instructions.append)
    return instructions


def make_engine(
    handler: StagedHandler[Any, Any],
    guard_defs: Collection[GuardDef[Any] | GuardInputDef[Any]] = (),
    middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] = (),
    command_middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] | None = None,
    command_def_type: type[StagedCommandDef[Any]] | type[AtomicCommandDef[Any]] = StagedCommandDef,
    event_defs: Collection[EventDef[Any]] = (),
    event_types: Collection[type[Event]] = (),
) -> EngineWithoutSteps:
    return EngineWithoutSteps(
        command_defs=[
            command_def_type(
                name="test",
                message_type=TestCommand,
                handler=handler,  # pyright: ignore[reportArgumentType] - atomic tests also check what the handler type forbids
                middleware_defs=command_middleware_defs,
                event_types=event_types,
            ),
        ],
        event_defs=event_defs,
        guard_defs=guard_defs,
        middleware_defs=middleware_defs,
    )


def make_query_engine(
    handler: StagedHandler[Any, Any],
    guard_defs: Collection[GuardDef[Any] | GuardInputDef[Any]] = (),
    middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] = (),
    query_middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] | None = None,
) -> EngineWithoutSteps:
    return EngineWithoutSteps(
        query_defs=[
            QueryDef(
                name="test_query",
                message_type=TestQuery,
                handler=handler,  # pyright: ignore[reportArgumentType] - query tests also check what the handler type forbids
                middleware_defs=query_middleware_defs,
            ),
        ],
        guard_defs=guard_defs,
        middleware_defs=middleware_defs,
    )


def handle_without_effects() -> Effectful[str, Effect[Any]]:
    yield from ()
    return "command_result"


def handle_with_three_effects() -> Effectful[
    str, TestInternalEffect | TestExternalReadEffect | TestDatabaseWriteEffect
]:
    yield from TestInternalEffect()
    yield from TestExternalReadEffect()
    yield from TestDatabaseWriteEffect()
    return "command_result"


def handle_service_with_three_effects(service: Service) -> Effectful[str, Effect[Any]]:
    return (yield from handle_with_three_effects())


def collect_effect_ids(execution_plan: ExecutionPlan[Any]) -> Sequence[str]:
    return [instruction.call.effect_id for instruction in collect_effects(execution_plan)]


def run_plan(
    execution_plan: ExecutionPlan[Any],
    call_effect_handler: Callable[[CallEffectHandlerInstruction[Any]], object] = lambda instruction: None,
    on_transaction: Callable[[object], object] = lambda transaction: None,
) -> object:
    """Runs the plan like an environment, the functions play the effect handlers and the transactions."""
    try:
        instruction = execution_plan.send(None)
        while True:
            try:
                if isinstance(instruction, RunTransactionInstruction):
                    on_transaction(instruction.transaction)
                    result = run_plan(instruction.plan, call_effect_handler, on_transaction)
                else:
                    assert isinstance(instruction, CallEffectHandlerInstruction)
                    result = call_effect_handler(instruction)
            except Exception as exc:  # noqa: BLE001 - the plan decides how to handle the error
                instruction = execution_plan.throw(exc)
            else:
                instruction = execution_plan.send(result)
    except StopIteration as exc:
        return exc.value


def assert_runs_in_transaction(
    instruction: Instruction[Any],
    transaction: AnyTransaction,
    effect_instruction: CallEffectHandlerInstruction[Any],
    result: object,
) -> None:
    """Checks that the instruction runs only the effect in the transaction and returns the result of the effect."""
    assert isinstance(instruction, RunTransactionInstruction)
    assert instruction.transaction is transaction
    assert_generator(
        generator=instruction.plan,
        steps=[YieldStep(effect_instruction, result)],
        return_value=result,
    )


def make_expected_instruction(effect: HandledEffect[Any], message: Message[Any]) -> CallEffectHandlerInstruction[Any]:
    effect_call = EffectCall(
        message_id=MESSAGE_ID,
        message=message,
        effect_id=ANY,
        effect=effect,
    )
    return CallEffectHandlerInstruction(call=effect_call)


MESSAGE_ID = MessageId("5a1d4c1e-0b6f-4f0e-9d5b-2a8c7e3f1b40")
OTHER_MESSAGE_ID = MessageId("c3e8b2a7-9f14-4d6a-8b0e-71f5d2c9a6e3")
