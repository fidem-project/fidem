"""The business logic of the wallets: messages, guards and their handlers.

A user registers, logs in and transfers money to another user. A transfer is an atomic command: it checks
the balance in the read phase and records the transfer with its event in one transaction. The dispatcher
of the outbox delivers the event to the handlers, which notify the recipient and record the activity of both users.
"""

from collections.abc import Sequence
from dataclasses import field
from datetime import datetime, timedelta
from typing import Final

from pydantic.dataclasses import dataclass

from examples.webapp.domain import (
    Activity,
    Amount,
    AuthenticationError,
    Email,
    InsufficientFundsError,
    InvalidCredentialsError,
    Participant,
    PasswordHash,
    RecipientNotFoundError,
    SelfTransferError,
    Session,
    Transfer,
    User,
    hash_token,
)
from examples.webapp.effects import (
    CreateSessionEffect,
    CreateUserEffect,
    DeleteSessionEffect,
    FindCredentialsEffect,
    FindSessionEffect,
    FindUserEffect,
    GetUserEffect,
    ListActivityEffect,
    ListTransfersEffect,
    RecordActivityEffect,
    RecordTransferEffect,
    SendEmailEffect,
)
from fidem import (
    AtomicEffectful,
    Command,
    Effectful,
    Event,
    NowEffect,
    Query,
    QueryEffect,
    QueryEffectful,
    RandomBytesEffect,
    StagedEffectful,
    WriteTransaction,
    WriteTransactionEffect,
    WriteTransactionEffectful,
    command,
    command_handler,
    event,
    event_handler,
    guard,
    guard_input,
    query_handler,
)

__all__ = [
    "AccessToken",
    "ListActivityQuery",
    "ListTransfersQuery",
    "LogInCommand",
    "LogOutCommand",
    "MeQuery",
    "RegisterUserCommand",
    "SessionToken",
    "TransferCommand",
    "TransferMade",
]

SALT_SIZE: Final = 16
TOKEN_SIZE: Final = 32
SESSION_LIFETIME: Final = timedelta(days=1)


# ── Messages ──────────────────────────────────────────────
# Commands are the bodies of the requests, so the web layer needs no schemas of its own.
@command("register_user")
@dataclass(frozen=True, slots=True)
class RegisterUserCommand(Command[User]):
    email: Email
    password: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class SessionToken:
    token: str = field(repr=False)
    expires_at: datetime


@command("log_in")
@dataclass(frozen=True, slots=True)
class LogInCommand(Command[SessionToken]):
    email: Email
    password: str = field(repr=False)


@command("log_out")
@dataclass(frozen=True, slots=True)
class LogOutCommand(Command[None]):
    pass


# The sender is the current user, a guard finds it by the token.
@command("transfer")
@dataclass(frozen=True, slots=True)
class TransferCommand(Command[Transfer]):
    recipient_email: Email
    amount: Amount


@dataclass(frozen=True, slots=True)
class MeQuery(Query[User]):
    pass


@dataclass(frozen=True, slots=True)
class ListTransfersQuery(Query[Sequence[Transfer]]):
    pass


@dataclass(frozen=True, slots=True)
class ListActivityQuery(Query[Sequence[Activity]]):
    pass


@event("transfer_made")
@dataclass(frozen=True, slots=True)
class TransferMade(Event):
    transfer: Transfer


# ── Guards ────────────────────────────────────────────────
# The web layer passes the token of each request apart from the message, `None` when the request has none.
@guard_input
@dataclass(frozen=True, slots=True)
class AccessToken:
    raw: str | None = field(repr=False)


# A handler that takes `Session` or `User` runs only for a logged-in user.
@guard
def current_session(token: AccessToken) -> Effectful[Session, QueryEffect]:
    if token.raw is None:
        raise AuthenticationError("Not logged in")
    session = yield from FindSessionEffect(hash_token(token.raw))
    now = yield from NowEffect()
    if session is None or session.expires_at <= now:
        raise AuthenticationError("Invalid or expired token")
    return session


@guard
def current_user(session: Session) -> Effectful[User, QueryEffect]:
    return (yield from GetUserEffect(session.user_id))


# ── Users and sessions ────────────────────────────────────
@WriteTransaction
def create_user(email: Email, password: PasswordHash) -> WriteTransactionEffectful[User]:
    return (yield from CreateUserEffect(email, password))


@command_handler
def register_user(command: RegisterUserCommand) -> AtomicEffectful[User]:
    salt = yield from RandomBytesEffect(SALT_SIZE)
    return create_user(command.email, PasswordHash.create(command.password, salt))


@WriteTransaction
def start_session(session: Session, token: str) -> WriteTransactionEffectful[SessionToken]:
    yield from CreateSessionEffect(session)
    return SessionToken(token=token, expires_at=session.expires_at)


# A retry draws a new token and starts another session, the session of the failed attempt just expires.
@command_handler
def log_in(command: LogInCommand) -> AtomicEffectful[SessionToken]:
    credentials = yield from FindCredentialsEffect(command.email)
    if credentials is None or not credentials.password.matches(command.password):
        raise InvalidCredentialsError
    token = (yield from RandomBytesEffect(TOKEN_SIZE)).hex()
    now = yield from NowEffect()
    session = Session(token_hash=hash_token(token), user_id=credentials.user_id, expires_at=now + SESSION_LIFETIME)
    return start_session(session, token)


@WriteTransaction
def end_session(session: Session) -> WriteTransactionEffectful[None]:
    yield from DeleteSessionEffect(session.token_hash)


# An atomic handler without reads is a plain function that returns its write.
@command_handler
def log_out(session: Session, command: LogOutCommand) -> WriteTransactionEffect[None]:
    return end_session(session)


# ── Transfers ─────────────────────────────────────────────
# The event goes to the outbox in the transaction that moves the money.
@WriteTransaction
def record_transfer(
    sender: Participant,
    recipient: Participant,
    amount: Amount,
    created_at: datetime,
) -> WriteTransactionEffectful[Transfer, TransferMade]:
    transfer = yield from RecordTransferEffect(sender, recipient, amount, created_at)
    yield from TransferMade(transfer)
    return transfer


# The read phase rejects a hopeless transfer before the transaction, the write checks the balance again,
# because a concurrent transfer may spend the money in between.
@command_handler
def transfer_money(sender: User, command: TransferCommand) -> AtomicEffectful[Transfer, TransferMade]:
    if command.recipient_email == sender.email:
        raise SelfTransferError
    if sender.balance < command.amount:
        raise InsufficientFundsError
    recipient = yield from FindUserEffect(command.recipient_email)
    if recipient is None:
        raise RecipientNotFoundError(command.recipient_email)
    now = yield from NowEffect()
    return record_transfer(
        Participant(id=sender.id, email=sender.email),
        Participant(id=recipient.id, email=recipient.email),
        command.amount,
        now,
    )


@event_handler
def notify_recipient(event: TransferMade) -> StagedEffectful[None]:
    transfer = event.transfer
    yield from SendEmailEffect(
        to=transfer.recipient.email,
        subject="You received money",
        text=f"{transfer.sender.email} sent you {transfer.amount}",
    )


@WriteTransaction
def record_transfer_activity(transfer: Transfer) -> WriteTransactionEffectful[None]:
    sent = Activity(text=f"Sent {transfer.amount} to {transfer.recipient.email}", created_at=transfer.created_at)
    received = Activity(text=f"Received {transfer.amount} from {transfer.sender.email}", created_at=transfer.created_at)
    yield from RecordActivityEffect(transfer.sender.id, sent)
    yield from RecordActivityEffect(transfer.recipient.id, received)


@event_handler
def record_activity(event: TransferMade) -> WriteTransactionEffect[None]:
    return record_transfer_activity(event.transfer)


# ── Queries ───────────────────────────────────────────────
# The guard has already read the user, so the handler only returns it.
@query_handler
def me(user: User, query: MeQuery) -> User:
    return user


@query_handler
def list_transfers(user: User, query: ListTransfersQuery) -> QueryEffectful[Sequence[Transfer]]:
    return (yield from ListTransfersEffect(user.id))


@query_handler
def list_activity(user: User, query: ListActivityQuery) -> QueryEffectful[Sequence[Activity]]:
    return (yield from ListActivityEffect(user.id))
