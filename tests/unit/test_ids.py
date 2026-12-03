"""Ids are stored with the results of the effects, so their derivation must never change.

The expected values were computed once. A failure means that the derivation changed: in fidem, in the stream names
of the engine or in `uuid` of the standard library. Fix the derivation rather than the values.
"""

from uuid import NAMESPACE_DNS, UUID, uuid5

import pytest

from fidem.core._ids import (
    EffectIdStream,
    delivery_message_id,
    message_id_from_key,
    new_message_id,
    parse_message_id,
)
from fidem.core.effects import Effectful, EffectId
from fidem.core.guards import GuardDef
from fidem.core.messages import MessageId, QueryEffect
from fidem.core.middlewares import MiddlewareDef
from fidem.core.operation_engine.definitions import MessageMiddlewareEffectful, Proceed
from tests.effects import TestExternalReadEffect, TestInternalEffect
from tests.messages import TestCommand
from tests.unit.operation_engine.helpers import (
    MESSAGE_ID,
    OTHER_MESSAGE_ID,
    Service,
    collect_effect_ids,
    handle_service_with_three_effects,
    make_engine,
)


def test_uuid5_matches_rfc_9562() -> None:
    assert str(uuid5(NAMESPACE_DNS, "www.example.com")) == "2ed6657d-e927-568b-95e1-2665a8aea6a2"


@pytest.mark.parametrize(
    ("key", "message_id"),
    [
        pytest.param("request-42", "f46ce9c6-bc6c-56f1-aff2-7517e8b9b0b7", id="ascii"),
        pytest.param("ключ-идемпотентности", "0dd62e4c-89bd-5a56-9a55-ad9deb5e9b93", id="unicode"),
        pytest.param("k" * 300, "b3250299-e979-5f2b-8ba5-5287372949a5", id="long"),
    ],
)
def test_derives_message_id_from_key(key: str, message_id: str) -> None:
    assert message_id_from_key(key) == message_id


@pytest.mark.parametrize(
    ("message_id", "stream", "effect_ids"),
    [
        pytest.param(
            MESSAGE_ID,
            "handler",
            [
                "8ecb7117-cd3f-531e-89e0-6ecefbcff29e",
                "46cedb4e-5de4-5a41-9b4b-429d77578529",
                "31db3749-b9ee-5c55-bd09-5be3f54be4a5",
            ],
            id="handler",
        ),
        pytest.param(
            MESSAGE_ID,
            "middleware:retry",
            [
                "6aa95979-ae9f-5997-988c-4a504f234e55",
                "add41eea-0c44-56c2-8b78-5f6a468d11d1",
                "03923371-05c8-5500-908d-fd7caaf53653",
            ],
            id="middleware",
        ),
        pytest.param(
            MESSAGE_ID,
            "guard:user",
            [
                "bd3fad38-38c0-5101-89a8-f5cb9e3c5e6d",
                "313f4f1f-d61b-5c33-a67e-99e3f216fb15",
                "31b64723-8c08-5c72-902b-655b8d3cbf4d",
            ],
            id="guard",
        ),
        pytest.param(
            OTHER_MESSAGE_ID,
            "handler",
            [
                "f1205423-ec33-5a48-877e-56978dac9b83",
                "55539cc0-4b40-58b0-87a9-292821b75750",
                "445eb020-0eba-59aa-8bf2-f1ae7d64198f",
            ],
            id="other message",
        ),
    ],
)
def test_derives_effect_ids_of_stream(message_id: MessageId, stream: str, effect_ids: list[str]) -> None:
    generate_effect_id = EffectIdStream(parse_message_id(message_id), stream)

    assert [generate_effect_id() for _ in effect_ids] == effect_ids


def test_derives_delivery_message_id_from_event_id_and_handler() -> None:
    event_id = EffectId("0e2c5b7a-3d41-5f86-9a1c-6b8e4d2f7a90")

    assert delivery_message_id(event_id, "notify") == "5ae1608c-e05d-5585-8077-409116c3b0a1"


def test_engine_names_streams_of_guards_middlewares_and_handler() -> None:
    def make_service() -> Effectful[Service, QueryEffect]:
        yield from TestInternalEffect()
        return Service()

    def retry(service: Service) -> MessageMiddlewareEffectful[object]:
        yield from TestExternalReadEffect()
        return (yield from Proceed())

    engine = make_engine(
        handler=handle_service_with_three_effects,
        guard_defs=[GuardDef("make_service", make_service)],
        middleware_defs=[MiddlewareDef("retry", retry)],
    )

    assert collect_effect_ids(engine.handle(TestCommand(), MESSAGE_ID)) == [
        # The stream of the guard is named after the guard.
        "71026be0-2976-52bf-b60f-103f3ead4bb5",
        "6aa95979-ae9f-5997-988c-4a504f234e55",
        "8ecb7117-cd3f-531e-89e0-6ecefbcff29e",
        "46cedb4e-5de4-5a41-9b4b-429d77578529",
        "31db3749-b9ee-5c55-bd09-5be3f54be4a5",
    ]


def test_raises_value_error_for_empty_key() -> None:
    with pytest.raises(ValueError, match="empty"):
        message_id_from_key("")


def test_derives_message_id_different_from_key_that_is_message_id() -> None:
    assert message_id_from_key(MESSAGE_ID) != MESSAGE_ID


def test_raises_value_error_for_message_id_that_is_not_uuid() -> None:
    with pytest.raises(ValueError, match="'event:handler' is not a UUID"):
        parse_message_id(MessageId("event:handler"))


@pytest.mark.parametrize(
    ("message_id", "version"),
    [
        pytest.param(new_message_id(), 4, id="random"),
        pytest.param(message_id_from_key("request-42"), 5, id="derived"),
    ],
)
def test_formats_message_id_as_canonical_uuid(message_id: MessageId, version: int) -> None:
    assert type(message_id) is MessageId
    assert message_id == str(UUID(message_id))
    assert UUID(message_id).version == version
