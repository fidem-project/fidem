from collections.abc import Mapping, Sequence
from typing import Any

import pytest
from asyncpg import Connection

from examples.webapp.application import create_fidem
from examples.webapp.domain import Session, User
from examples.webapp.effects import RecordTransferEffect
from examples.webapp.logic import AccessToken, TransferCommand, TransferMade
from examples.webapp.settings import Settings
from fidem import Definition
from fidem.core import (
    ApplicationModel,
    DependencyKey,
    HandlerModel,
    MessageDef,
)
from fidem.core.di.core import MESSAGE_KEY
from fidem.core.di.effects import EFFECT_ID_KEY, EFFECT_KEY
from fidem.ext.asyncpg import AsyncpgOutbox
from fidem.ext.dashboard.agent import AGENT_NAME
from tests.models import bindings

SESSION_KEY = DependencyKey(name="current_session", type=Session)
USER_KEY = DependencyKey(name="current_user", type=User)
ACCESS_TOKEN_KEY = DependencyKey(name="access_token", type=AccessToken)
DISPATCHER_NAME = "fidem.outbox_dispatcher"


def make_model(role: str) -> ApplicationModel:
    """Makes the model of the role like `web.py` and `worker.py` do, the model needs no database."""
    outboxes: Mapping[str, Definition] = {"web": AsyncpgOutbox().writer, "worker": AsyncpgOutbox()}
    return create_fidem(Settings(database_url="postgresql://unused"), outboxes[role], role=role).model


def message(model: ApplicationModel, message_type: type[Any]) -> HandlerModel[MessageDef[Any]]:
    [found] = [
        message for message in model.operation_engine.messages if message.definition.message_type is message_type
    ]
    return found


def services(model: ApplicationModel) -> Sequence[str]:
    return [service.key.name for service in model.services]


@pytest.mark.parametrize("role", ["web", "worker"])
class TestWebappModel:
    def test_describes_transfer_with_guards_their_input_and_event(self, role: str) -> None:
        transfer = message(make_model(role), TransferCommand)

        assert transfer.middlewares == ()
        assert transfer.guards == (SESSION_KEY, USER_KEY)
        assert transfer.inputs == {ACCESS_TOKEN_KEY}
        assert transfer.events == (TransferMade,)
        assert bindings(transfer.handler) == {"sender": USER_KEY, "command": MESSAGE_KEY}

    def test_describes_handlers_of_transfer_event(self, role: str) -> None:
        [event] = make_model(role).operation_engine.events

        assert event.definition.event_type is TransferMade
        assert [(handler.definition.name, handler.guards, handler.events) for handler in event.handlers] == [
            ("notify_recipient", (), ()),
            ("record_activity", (), ()),
        ]

    def test_binds_effect_handler_to_connection_and_builtins(self, role: str) -> None:
        [record_transfer] = [
            effect for effect in make_model(role).effects if effect.definition.effect_type is RecordTransferEffect
        ]

        assert bindings(record_transfer.handler) == {
            "connection": DependencyKey(name="connection", type=Connection),
            "effect": EFFECT_KEY,
            "effect_id": EFFECT_ID_KEY,
        }


class TestRoles:
    def test_runs_outbox_dispatcher_only_in_worker(self) -> None:
        assert services(make_model("web")) == []
        assert services(make_model("worker")) == [DISPATCHER_NAME]


class TestDashboard:
    def test_runs_agent_only_with_url_of_dashboard(self) -> None:
        settings = Settings(database_url="postgresql://unused", dashboard_url="ws://dashboard/agent")

        assert services(create_fidem(settings, AsyncpgOutbox().writer, role="web").model) == [AGENT_NAME]
