from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated, Any, Literal

import msgspec
import pytest

from examples.webapp.application import create_fidem
from examples.webapp.settings import Settings
from fidem import (
    CallNext,
    Command,
    Definition,
    EffectCall,
    Event,
    ExternalWriteEffect,
    MessageId,
    MessageMiddlewareEffectful,
    Proceed,
    Query,
    command,
    command_handler,
    effect,
    effect_handler,
    event,
    event_handler,
    guard,
    guard_input,
    instance,
    middleware,
    query,
    query_handler,
)
from fidem._decorators import EffectMiddlewares, MessageMiddlewares
from fidem.ext.asyncpg import AsyncpgOutbox
from fidem.ext.dashboard.manifest import build_manifest, manifest_hash
from fidem.ext.dashboard.protocol import (
    Argument,
    Dependency,
    Function,
    Manifest,
    Middleware,
)
from fidem.ext.pydantic import PydanticSerializer
from tests.applications import make_fidem
from tests.unit.dashboard.declarations import Opaque, unfixed


def webapp_manifest(role: str) -> Manifest:
    outboxes: Mapping[str, Definition] = {"web": AsyncpgOutbox().writer, "worker": AsyncpgOutbox()}
    fidem = create_fidem(Settings(database_url="postgresql://unused"), outboxes[role], role=role)
    return build_manifest(fidem.model, PydanticSerializer())


def manifest(
    *definitions: Definition,
    middlewares: MessageMiddlewares = (),
    effect_middlewares: EffectMiddlewares = (),
) -> Manifest:
    fidem = make_fidem(
        definitions=definitions,
        middlewares=middlewares,
        effect_middlewares=effect_middlewares,
        stdlib=False,
    )
    return build_manifest(fidem.model, PydanticSerializer())


def names(entries: Sequence[Mapping[str, Any]]) -> Sequence[str]:
    return [entry["name"] for entry in entries]


def entry[EntryT: Mapping[str, Any]](entries: Sequence[EntryT], name: str) -> EntryT:
    [found] = [entry for entry in entries if entry["name"] == name]
    return found


# ── Declarations of the tests ─────────────────────────────
@command("rename_note")
@dataclass(frozen=True, slots=True)
class RenameNote(Command[int]):
    """Renames a note.

    The title may repeat.
    """

    title: str


@command_handler
def rename_note(command: RenameNote) -> int:
    """Keeps the old title in the history."""
    return len(command.title)


@command("archive_note")
@dataclass(frozen=True, slots=True)
class ArchiveNote(Command[None]):
    note_id: int


@command_handler
def archive_note(command: ArchiveNote) -> None:
    pass


class ArchiveNoteLater(ArchiveNote):
    pass


@command("archive_note_later")
@dataclass(frozen=True, slots=True)
class ArchiveNoteLaterCommand(ArchiveNoteLater):
    pass


@command_handler
def archive_note_later(command: ArchiveNoteLaterCommand) -> None:
    pass


@middleware(name="audit")
def audit_middleware(message_id: MessageId) -> MessageMiddlewareEffectful[object]:
    """Records who runs the message."""
    return (yield Proceed())


@middleware(name="audit")
def strict_audit_middleware(message_id: MessageId) -> MessageMiddlewareEffectful[object]:
    """Another middleware with the name of a shared one."""
    return (yield Proceed())


@command("pin_note")
@dataclass(frozen=True, slots=True)
class PinNote(Command[None]):
    pass


@command_handler(middlewares=[strict_audit_middleware])
def pin_note(command: PinNote) -> None:
    pass


@command("unpin_note")
@dataclass(frozen=True, slots=True)
class UnpinNote(Command[None]):
    pass


@command_handler(middlewares=[audit_middleware])
def unpin_note(command: UnpinNote) -> None:
    pass


@event("note_pinned")
@dataclass(frozen=True, slots=True)
class NotePinned(Event):
    pass


@event_handler(middlewares=[strict_audit_middleware])
def remember_pin(event: NotePinned) -> None:
    pass


async def time_effect(call: EffectCall, call_next: CallNext) -> object:
    """Measures how long the effect runs."""
    return await call_next()


async def retry_effect(call: EffectCall, call_next: CallNext) -> object:
    return await call_next()


@query("find_opaque")
@dataclass(frozen=True, slots=True)
class FindOpaque(Query[Opaque]):
    pass


@query_handler
def find_opaque(query: FindOpaque) -> Opaque:
    return Opaque()


@query("count_any")
@dataclass(frozen=True, slots=True)
class CountAny(Query):  # pyright: ignore[reportMissingTypeArgument] - the result of a bare generic is Any
    pass


@query_handler
def count_any(query: CountAny) -> int:
    return 0


@guard_input("api_key")
@dataclass(frozen=True, slots=True)
class ApiKey:
    raw: str


@guard_input("connection")
class Connection:
    """A plain class, like an object of a web framework: pydantic builds no schema of it."""


@guard
def client(key: ApiKey, connection: Connection) -> str:
    return key.raw


@query("whoami")
@dataclass(frozen=True, slots=True)
class WhoAmI(Query[str]):
    pass


@query_handler
def whoami(client: str, query: WhoAmI) -> str:
    return client


@effect("send_postcard")
@dataclass(frozen=True, slots=True)
class SendPostcardEffect(ExternalWriteEffect[None]):
    """Sends a postcard by mail."""


@effect_handler
async def send_postcard(effect: SendPostcardEffect) -> None:
    pass


@effect("send_letter")
@dataclass(frozen=True, slots=True)
class SendLetterEffect(ExternalWriteEffect[None]):
    pass


@effect_handler(middlewares=[retry_effect])
async def send_letter(effect: SendLetterEffect) -> None:
    pass


@effect("send_parcel")
@dataclass(frozen=True, slots=True)
class SendParcelEffect(ExternalWriteEffect[None]):
    pass


@effect_handler(middlewares=[time_effect])
async def send_parcel(effect: SendParcelEffect) -> None:
    pass


# ── Tests ─────────────────────────────────────────────────
@pytest.mark.parametrize("role", ["web", "worker"])
class TestWebappManifest:
    def test_lists_declarations_sorted_by_name(self, role: str) -> None:
        manifest = webapp_manifest(role)

        assert names(manifest["commands"]) == ["log_in", "log_out", "register_user", "transfer"]
        assert names(manifest["queries"]) == ["list_activity", "list_transfers", "me"]
        assert names(manifest["events"]) == ["transfer_made"]
        assert names(manifest["guards"]) == ["current_session", "current_user"]
        assert names(manifest["inputs"]) == ["access_token"]

    def test_describes_transfer_with_guards_input_and_event(self, role: str) -> None:
        transfer = entry(webapp_manifest(role)["commands"], "transfer")

        assert {key: value for key, value in transfer.items() if key not in {"schema", "result_schema"}} == {
            "name": "transfer",
            "version": 1,
            "type": "examples.webapp.logic.TransferCommand",
            "doc": None,
            "schema_error": None,
            "result": "examples.webapp.domain.Transfer",
            "result_schema_error": None,
            "kind": "atomic",
            "handler": Function(
                path="examples.webapp.logic.transfer_money",
                doc=None,
                arguments=[
                    Argument(parameter="sender", dependency="current_user"),
                    Argument(parameter="command", dependency="message"),
                ],
            ),
            "middlewares": [],
            "guards": ["current_session", "current_user"],
            "inputs": ["access_token"],
            "events": ["transfer_made"],
        }
        assert transfer["schema"] is not None
        assert transfer["schema"]["required"] == ["recipient_email", "amount"]

    def test_describes_handlers_of_event(self, role: str) -> None:
        [transfer_made] = webapp_manifest(role)["events"]

        assert [(handler["name"], handler["kind"], handler["guards"]) for handler in transfer_made["handlers"]] == [
            ("notify_recipient", "staged", []),
            ("record_activity", "atomic", []),
        ]

    def test_describes_guards_by_type_of_value(self, role: str) -> None:
        guards = webapp_manifest(role)["guards"]

        assert [(guard["name"], guard["type"], guard["function"]["arguments"]) for guard in guards] == [
            (
                "current_session",
                "examples.webapp.domain.Session",
                [Argument(parameter="token", dependency="access_token")],
            ),
            (
                "current_user",
                "examples.webapp.domain.User",
                [Argument(parameter="session", dependency="current_session")],
            ),
        ]

    def test_writes_effect_category_and_handler(self, role: str) -> None:
        record_transfer = entry(webapp_manifest(role)["effects"], "record_transfer")

        assert record_transfer["category"] == "DatabaseWriteEffect"
        assert record_transfer["handler"]["arguments"] == [
            Argument(parameter="connection", dependency="connection"),
            Argument(parameter="effect", dependency="effect"),
            Argument(parameter="effect_id", dependency="effect_id"),
        ]

    def test_lists_builtin_dependencies_without_factory(self, role: str) -> None:
        dependencies = webapp_manifest(role)["dependencies"]

        assert entry(dependencies, "message_id") == Dependency(
            name="message_id",
            type="fidem.core.messages.MessageId",
            lifetime="message",
            factory=None,
        )

    def test_hash_is_stable_between_builds(self, role: str) -> None:
        assert manifest_hash(webapp_manifest(role)) == manifest_hash(webapp_manifest(role))

    def test_passes_validation_of_protocol_models(self, role: str) -> None:
        manifest = webapp_manifest(role)

        assert msgspec.convert(manifest, Manifest) == manifest


class TestRoles:
    def test_only_worker_has_outbox_dispatcher(self) -> None:
        assert "fidem.outbox_dispatcher" not in names(webapp_manifest("web")["dependencies"])
        assert entry(webapp_manifest("worker")["dependencies"], "fidem.outbox_dispatcher")["lifetime"] == "service"

    def test_web_and_worker_have_different_hashes(self) -> None:
        assert manifest_hash(webapp_manifest("web")) != manifest_hash(webapp_manifest("worker"))


class TestHash:
    def test_does_not_depend_on_order_of_declarations(self) -> None:
        assert manifest_hash(manifest(rename_note, archive_note)) == manifest_hash(manifest(archive_note, rename_note))

    def test_changes_with_declarations(self) -> None:
        assert manifest_hash(manifest(rename_note)) != manifest_hash(manifest(rename_note, archive_note))


class TestDoc:
    def test_takes_own_docstrings_of_message_and_handler(self) -> None:
        rename = entry(manifest(rename_note)["commands"], "rename_note")

        assert (rename["doc"], rename["handler"]["doc"]) == (
            "Renames a note.\n\nThe title may repeat.",
            "Keeps the old title in the history.",
        )

    def test_drops_docstring_generated_by_dataclass(self) -> None:
        assert entry(manifest(archive_note)["commands"], "archive_note")["doc"] is None

    def test_does_not_inherit_docstring_of_base(self) -> None:
        assert entry(manifest(archive_note_later)["commands"], "archive_note_later")["doc"] is None

    def test_takes_docstring_of_effect(self) -> None:
        assert entry(manifest(send_postcard)["effects"], "send_postcard")["doc"] == "Sends a postcard by mail."


class TestMiddlewares:
    def test_lists_shared_middleware_once(self) -> None:
        manifest_ = manifest(rename_note, archive_note, middlewares=[audit_middleware])

        assert manifest_["message_middlewares"] == [
            Middleware(
                name="audit",
                function=Function(
                    path="tests.unit.dashboard.test_manifest.audit_middleware",
                    doc="Records who runs the message.",
                    arguments=[Argument(parameter="message_id", dependency="message_id")],
                ),
            ),
        ]
        assert [command["middlewares"] for command in manifest_["commands"]] == [["audit"], ["audit"]]

    def test_names_own_middleware_after_its_operation(self) -> None:
        manifest_ = manifest(rename_note, pin_note, NotePinned, remember_pin, middlewares=[audit_middleware])

        assert names(manifest_["message_middlewares"]) == ["audit", "note_pinned.remember_pin.audit", "pin_note.audit"]
        assert entry(manifest_["commands"], "pin_note")["middlewares"] == ["pin_note.audit"]
        [remember] = entry(manifest_["events"], "note_pinned")["handlers"]
        assert remember["middlewares"] == ["note_pinned.remember_pin.audit"]

    def test_refers_to_shared_middleware_from_own_list(self) -> None:
        manifest_ = manifest(unpin_note, middlewares=[audit_middleware])

        assert names(manifest_["message_middlewares"]) == ["audit"]
        assert entry(manifest_["commands"], "unpin_note")["middlewares"] == ["audit"]

    def test_lists_effect_middlewares_like_message_ones(self) -> None:
        manifest_ = manifest(send_postcard, send_letter, send_parcel, effect_middlewares=[time_effect])

        assert {effect["name"]: effect["middlewares"] for effect in manifest_["effects"]} == {
            "send_letter": ["send_letter.retry_effect"],
            "send_parcel": ["time_effect"],
            "send_postcard": ["time_effect"],
        }
        assert names(manifest_["effect_middlewares"]) == ["send_letter.retry_effect", "time_effect"]

    def test_describes_effect_middleware_without_bindings(self) -> None:
        manifest_ = manifest(send_postcard, effect_middlewares=[time_effect])

        assert manifest_["effect_middlewares"] == [
            Middleware(
                name="time_effect",
                function=Function(
                    path="tests.unit.dashboard.test_manifest.time_effect",
                    doc="Measures how long the effect runs.",
                    arguments=[],
                ),
            ),
        ]


class TestSchema:
    def test_writes_error_for_type_without_schema(self) -> None:
        find = entry(manifest(find_opaque)["queries"], "find_opaque")

        assert find["result"] == "tests.unit.dashboard.declarations.Opaque"
        assert find["result_schema"] is None
        assert find["result_schema_error"] is not None
        assert find["result_schema_error"].startswith("PydanticSchemaGenerationError: ")

    def test_result_of_bare_generic_is_any(self) -> None:
        count = entry(manifest(count_any)["queries"], "count_any")

        assert (count["result"], count["result_schema"], count["result_schema_error"]) == ("typing.Any", {}, None)

    def test_writes_error_for_result_left_type_variable(self) -> None:
        generic = entry(manifest(unfixed)["queries"], "generic")

        assert (generic["result_schema"], generic["result_schema_error"]) == (
            None,
            "The result is the type variable ResultT",
        )

    def test_writes_schema_of_input(self) -> None:
        inputs = manifest(ApiKey, Connection, client, whoami)["inputs"]

        assert entry(inputs, "api_key")["schema"] == PydanticSerializer().codec(ApiKey).json_schema()
        assert entry(inputs, "api_key")["schema_error"] is None

    def test_writes_error_for_input_without_schema(self) -> None:
        connection = entry(manifest(ApiKey, Connection, client, whoami)["inputs"], "connection")

        assert connection["schema"] is None
        assert connection["schema_error"] is not None
        assert connection["schema_error"].startswith("PydanticSchemaGenerationError: ")


class TestEffect:
    def test_category_is_nearest_base_of_core(self) -> None:
        assert entry(manifest(send_postcard)["effects"], "send_postcard")["category"] == "ExternalWriteEffect"


class TestTypeNames:
    @pytest.mark.parametrize(
        argnames=("type_", "expected"),
        argvalues=[
            pytest.param(int, "int", id="builtin"),
            pytest.param(list[RenameNote], "list[tests.unit.dashboard.test_manifest.RenameNote]", id="generic"),
            pytest.param(Sequence[int] | None, "collections.abc.Sequence[int] | None", id="union"),
            pytest.param(Annotated[int, "positive"], "int", id="annotated"),
            pytest.param(Literal["a", 1], "typing.Literal['a', 1]", id="literal"),
        ],
    )
    def test_writes_type_like_typing(self, type_: object, expected: str) -> None:
        dependencies = manifest(instance(object(), name="value", type=type_))["dependencies"]

        assert entry(dependencies, "value")["type"] == expected
