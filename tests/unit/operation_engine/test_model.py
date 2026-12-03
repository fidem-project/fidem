from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any

import pytest

from fidem.core.di.core import MESSAGE_ID_KEY, MESSAGE_KEY, DependencyKey
from fidem.core.effects import Effect, Effectful
from fidem.core.guards import GuardDef, GuardInputDef
from fidem.core.messages import Event, MessageId, QueryEffect, StagedEffectful
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.definitions import (
    EventDef,
    MessageMiddleware,
    MessageMiddlewareEffectful,
    Proceed,
    StagedCommandDef,
    StagedEventHandlerDef,
)
from fidem.core.operation_engine.engine import OperationEngineImpl
from tests.messages import OtherEvent, TestCommand, TestEvent
from tests.models import bindings
from tests.unit.operation_engine.helpers import handle_without_effects, make_engine, make_query_engine


@dataclass(frozen=True, slots=True)
class Token:
    value: str


@dataclass(frozen=True, slots=True)
class Session:
    token: Token


@dataclass(frozen=True, slots=True)
class User:
    session: Session


TOKEN_KEY = DependencyKey(name="token", type=Token)
SESSION_KEY = DependencyKey(name="session", type=Session)
USER_KEY = DependencyKey(name="user", type=User)


def session(token: Token) -> Effectful[Session, QueryEffect]:
    yield from ()
    return Session(token)


def user(session: Session) -> Effectful[User, QueryEffect]:
    yield from ()
    return User(session)


def audit(session: Session) -> MessageMiddlewareEffectful[object]:
    return (yield from Proceed())


def handle_as_user(user: User, command: TestCommand, message_id: MessageId) -> Effectful[str, Effect[Any]]:
    yield from ()
    return "command_result"


def handle_event(event: TestEvent) -> StagedEffectful[None, OtherEvent]:
    yield from ()


GUARD_DEFS = [GuardInputDef("token", Token), GuardDef("session", session), GuardDef("user", user)]


def make_engine_with_events(
    event_types: Collection[type[Event]],
    event_defs: Collection[EventDef[Any]] = (EventDef("test", TestEvent), EventDef("other", OtherEvent)),
) -> OperationEngineImpl:
    return make_engine(handle_without_effects, event_defs=event_defs, event_types=event_types)


class TestMessageModel:
    def test_describes_guards_of_middlewares_and_handler_each_after_its_guards(self) -> None:
        engine = make_engine(
            handler=handle_as_user,
            guard_defs=GUARD_DEFS,
            middleware_defs=[MiddlewareDef("audit", audit)],
        )

        [model] = engine.model.messages

        assert isinstance(model.definition, StagedCommandDef)
        assert model.definition.message_type is TestCommand
        assert model.guards == (SESSION_KEY, USER_KEY)
        assert model.inputs == {TOKEN_KEY}

    def test_binds_middlewares_and_handler_to_guard_values_and_builtins(self) -> None:
        engine = make_engine(
            handler=handle_as_user,
            guard_defs=GUARD_DEFS,
            middleware_defs=[MiddlewareDef("audit", audit)],
        )

        [model] = engine.model.messages

        assert [(middleware.name, bindings(middleware.middleware)) for middleware in model.middlewares] == [
            ("audit", {"session": SESSION_KEY}),
        ]
        assert model.handler.function is handle_as_user
        assert bindings(model.handler) == {"user": USER_KEY, "command": MESSAGE_KEY, "message_id": MESSAGE_ID_KEY}

    @pytest.mark.parametrize(
        ("own_middleware_defs", "expected_names"),
        [
            (None, ["first", "second"]),
            ([MiddlewareDef[MessageMiddleware]("own", audit)], ["own"]),
            ([], []),
        ],
    )
    def test_shows_middlewares_that_run(
        self,
        own_middleware_defs: Sequence[MiddlewareDef[MessageMiddleware]] | None,
        expected_names: Sequence[str],
    ) -> None:
        engine = make_engine(
            handler=handle_without_effects,
            guard_defs=GUARD_DEFS,
            middleware_defs=[MiddlewareDef("first", audit), MiddlewareDef("second", audit)],
            command_middleware_defs=own_middleware_defs,
        )

        [model] = engine.model.messages

        assert [middleware.name for middleware in model.middlewares] == expected_names

    def test_describes_query_without_events(self) -> None:
        engine = make_query_engine(handle_without_effects)

        [model] = engine.model.messages

        assert model.events == ()

    @pytest.mark.parametrize(
        ("event_types", "expected_events"),
        [
            ((TestEvent,), (TestEvent,)),
            ((OtherEvent, TestEvent), (TestEvent, OtherEvent)),
            ((Event,), (TestEvent, OtherEvent)),
            ((), ()),
        ],
    )
    def test_lists_declared_events_with_declared_base_standing_for_its_subclasses(
        self,
        event_types: Collection[type[Event]],
        expected_events: Sequence[type[Event]],
    ) -> None:
        engine = make_engine_with_events(event_types)

        [model] = engine.model.messages

        assert model.events == expected_events


class TestEventModel:
    def test_describes_handlers_of_each_event_and_events_without_handlers(self) -> None:
        handler_def = StagedEventHandlerDef("handler", handle_event, event_types=(OtherEvent,))
        test_event_def = EventDef("test", TestEvent, handler_defs=[handler_def])
        other_event_def = EventDef("other", OtherEvent)

        engine = make_engine_with_events(event_types=(), event_defs=[test_event_def, other_event_def])

        assert [(event.definition, len(event.handlers)) for event in engine.model.events] == [
            (test_event_def, 1),
            (other_event_def, 0),
        ]
        [handler] = engine.model.events[0].handlers
        assert handler.definition is handler_def
        assert handler.events == (OtherEvent,)
        assert handler.handler.function is handle_event


class TestGuardModel:
    def test_describes_guards_with_bindings_and_inputs(self) -> None:
        engine = make_engine(handle_without_effects, guard_defs=GUARD_DEFS)

        assert [(guard.key, guard.guard.function, bindings(guard.guard)) for guard in engine.model.guards] == [
            (SESSION_KEY, session, {"token": TOKEN_KEY}),
            (USER_KEY, user, {"session": SESSION_KEY}),
        ]
        assert engine.model.inputs == (TOKEN_KEY,)
