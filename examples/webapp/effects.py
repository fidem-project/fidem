"""Effects of the wallets. The business logic yields them, the handlers in `postgres.py` and `mail.py` run them."""

from collections.abc import Sequence
from datetime import datetime

from pydantic.dataclasses import dataclass

from examples.webapp.domain import (
    Activity,
    Amount,
    Credentials,
    Email,
    Participant,
    PasswordHash,
    Session,
    Transfer,
    User,
    UserId,
)
from fidem import DatabaseReadEffect, DatabaseWriteEffect, ExternalWriteEffect, effect

__all__ = [
    "CreateSessionEffect",
    "CreateUserEffect",
    "DeleteSessionEffect",
    "FindCredentialsEffect",
    "FindSessionEffect",
    "FindUserEffect",
    "GetUserEffect",
    "ListActivityEffect",
    "ListTransfersEffect",
    "RecordActivityEffect",
    "RecordTransferEffect",
    "SendEmailEffect",
]


# ── Users ─────────────────────────────────────────────────
@effect("create_user")
@dataclass(frozen=True, slots=True)
class CreateUserEffect(DatabaseWriteEffect[User]):
    """Raises `EmailTakenError`. A retry returns the user its first attempt created."""

    email: Email
    password: PasswordHash


@effect("get_user")
@dataclass(frozen=True, slots=True)
class GetUserEffect(DatabaseReadEffect[User]):
    user_id: UserId


@effect("find_user")
@dataclass(frozen=True, slots=True)
class FindUserEffect(DatabaseReadEffect[User | None]):
    email: Email


@effect("find_credentials")
@dataclass(frozen=True, slots=True)
class FindCredentialsEffect(DatabaseReadEffect[Credentials | None]):
    email: Email


# ── Sessions ──────────────────────────────────────────────
@effect("create_session")
@dataclass(frozen=True, slots=True)
class CreateSessionEffect(DatabaseWriteEffect[None]):
    session: Session


@effect("find_session")
@dataclass(frozen=True, slots=True)
class FindSessionEffect(DatabaseReadEffect[Session | None]):
    token_hash: str


@effect("delete_session")
@dataclass(frozen=True, slots=True)
class DeleteSessionEffect(DatabaseWriteEffect[None]):
    token_hash: str


# ── Transfers ─────────────────────────────────────────────
@effect("record_transfer")
@dataclass(frozen=True, slots=True)
class RecordTransferEffect(DatabaseWriteEffect[Transfer]):
    """Records the transfer and moves the money, raises `InsufficientFundsError`.

    A retry returns the transfer its first attempt recorded and does not move the money again.
    """

    sender: Participant
    recipient: Participant
    amount: Amount
    created_at: datetime


@effect("list_transfers")
@dataclass(frozen=True, slots=True)
class ListTransfersEffect(DatabaseReadEffect[Sequence[Transfer]]):
    """Incoming and outgoing transfers of the user, the latest first."""

    user_id: UserId


# ── Activity ──────────────────────────────────────────────
@effect("record_activity")
@dataclass(frozen=True, slots=True)
class RecordActivityEffect(DatabaseWriteEffect[None]):
    """A repeated delivery repeats the effect with the same id, so its handler skips the write."""

    user_id: UserId
    activity: Activity


@effect("list_activity")
@dataclass(frozen=True, slots=True)
class ListActivityEffect(DatabaseReadEffect[Sequence[Activity]]):
    """The activity of the user, the latest first."""

    user_id: UserId


# ── Email ─────────────────────────────────────────────────
@effect("send_email")
@dataclass(frozen=True, slots=True)
class SendEmailEffect(ExternalWriteEffect[None]):
    to: Email
    subject: str
    text: str
