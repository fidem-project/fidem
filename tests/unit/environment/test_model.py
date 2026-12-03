from collections.abc import AsyncGenerator, Sequence

import pytest

from fidem.core.di.core import MESSAGE_ID_KEY, MESSAGE_KEY, DependencyKey
from fidem.core.di.effects import (
    EFFECT_ID_KEY,
    EFFECT_KEY,
    TRANSACTION_CONTEXT_KEY,
    EffectDependencyDef,
    EffectDependencyLifetime,
)
from fidem.core.environment import CallNext, EffectDef, EffectMiddleware, EnvironmentImpl
from fidem.core.messages import MessageId
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.instructions import EffectCall
from tests.effects import TestInternalEffect
from tests.models import bindings
from tests.unit.environment.helpers import ENVIRONMENT_KEY, Config, Resource, make_operation_engine_mock

RESOURCE_KEY = DependencyKey(name="resource", type=Resource)
CONFIG_KEY = DependencyKey(name="config", type=Config)


async def resource() -> AsyncGenerator[Resource]:
    yield Resource()


async def config(resource: Resource, message_id: MessageId) -> AsyncGenerator[Config]:
    yield Config(f"{resource} {message_id}")


async def handle_internal(effect: TestInternalEffect, config: Config, message_id: MessageId) -> str:
    return f"{effect} {config} {message_id}"


async def log(effect_call: EffectCall, call_next: CallNext) -> object:
    return await call_next()


DEPENDENCY_DEFS = [
    EffectDependencyDef("resource", resource),
    EffectDependencyDef("config", config, lifetime=EffectDependencyLifetime.MESSAGE),
]


def make_environment(
    middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] | None = None,
) -> EnvironmentImpl:
    return EnvironmentImpl(
        operation_engine=make_operation_engine_mock(),
        effect_defs=[EffectDef("test_internal", TestInternalEffect, handle_internal, middleware_defs=middleware_defs)],
        dependency_defs=DEPENDENCY_DEFS,
        effect_middleware_defs=[MiddlewareDef("first", log), MiddlewareDef("second", log)],
    )


class TestEffectModel:
    def test_binds_handler_to_dependencies(self) -> None:
        environment = make_environment()

        [model] = environment.model.effects

        assert model.definition.effect_type is TestInternalEffect
        assert model.handler.function is handle_internal
        assert bindings(model.handler) == {"effect": EFFECT_KEY, "config": CONFIG_KEY, "message_id": MESSAGE_ID_KEY}

    @pytest.mark.parametrize(
        ("own_middleware_defs", "expected_names"),
        [
            (None, ("first", "second")),
            ([MiddlewareDef[EffectMiddleware]("own", log)], ("own",)),
            ([], ()),
        ],
    )
    def test_shows_middlewares_that_run(
        self,
        own_middleware_defs: Sequence[MiddlewareDef[EffectMiddleware]] | None,
        expected_names: Sequence[str],
    ) -> None:
        environment = make_environment(own_middleware_defs)

        [model] = environment.model.effects

        assert tuple(middleware_def.name for middleware_def in model.middlewares) == expected_names


class TestDependencyModel:
    def test_lists_builtin_dependencies_with_their_lifetimes_and_without_factories(self) -> None:
        environment = make_environment()

        builtins = [dependency for dependency in environment.model.dependencies if dependency.factory is None]

        assert [(dependency.key, dependency.lifetime) for dependency in builtins] == [
            (MESSAGE_KEY, EffectDependencyLifetime.MESSAGE),
            (MESSAGE_ID_KEY, EffectDependencyLifetime.MESSAGE),
            (TRANSACTION_CONTEXT_KEY, EffectDependencyLifetime.TRANSACTION),
            (EFFECT_ID_KEY, EffectDependencyLifetime.EFFECT),
            (ENVIRONMENT_KEY, EffectDependencyLifetime.SERVICE),
            (EFFECT_KEY, EffectDependencyLifetime.EFFECT),
        ]

    def test_lists_declared_dependencies_with_factories_bound_to_dependencies(self) -> None:
        environment = make_environment()

        assert [
            (dependency.key, dependency.lifetime, dependency.factory.function, bindings(dependency.factory))
            for dependency in environment.model.dependencies
            if dependency.factory is not None
        ] == [
            (RESOURCE_KEY, EffectDependencyLifetime.APPLICATION, resource, {}),
            (
                CONFIG_KEY,
                EffectDependencyLifetime.MESSAGE,
                config,
                {"resource": RESOURCE_KEY, "message_id": MESSAGE_ID_KEY},
            ),
        ]


class TestApplicationModel:
    def test_includes_model_of_engine(self) -> None:
        operation_engine = make_operation_engine_mock()

        environment = EnvironmentImpl(operation_engine=operation_engine)

        assert environment.model.operation_engine is operation_engine.model
