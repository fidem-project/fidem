"""The storage of the wallets in PostgreSQL: the pool, the tables and the handlers of the database effects.

Handlers get a plain asyncpg connection, it is in the transaction of the effect.
"""

from collections.abc import AsyncGenerator, Sequence
from typing import Final
from uuid import UUID, uuid5

from asyncpg import Connection, Pool, Record, create_pool

from examples.webapp.domain import (
    Activity,
    Credentials,
    EmailTakenError,
    InsufficientFundsError,
    Participant,
    PasswordHash,
    Session,
    Transfer,
    User,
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
)
from examples.webapp.settings import Settings
from fidem import EffectContext, dependency, effect_handler
from fidem.ext.asyncpg import MigrationSection

__all__ = [
    "WEBAPP_SECTION",
    "pool",
]

INITIAL_BALANCE: Final = 100
_USER_ID_NAMESPACE: Final = UUID("5b0f3c1e-8a2d-4e6b-9c7f-1d2e3f4a5b6c")

# The tables live in their own schema, so they do not clash with the tables of the other examples.
WEBAPP_SECTION: Final = MigrationSection(
    name="webapp",
    migrations=(
        """
        CREATE SCHEMA webapp;
        CREATE TABLE webapp.users (
            id uuid PRIMARY KEY,
            email text NOT NULL UNIQUE,
            password_digest bytea NOT NULL,
            password_salt bytea NOT NULL,
            balance numeric NOT NULL CHECK (balance >= 0)
        );
        CREATE TABLE webapp.sessions (
            token_hash text PRIMARY KEY,
            user_id uuid NOT NULL REFERENCES webapp.users,
            expires_at timestamptz NOT NULL
        );
        CREATE TABLE webapp.transfers (
            id text PRIMARY KEY,
            sender_id uuid NOT NULL REFERENCES webapp.users,
            recipient_id uuid NOT NULL REFERENCES webapp.users,
            amount numeric NOT NULL,
            created_at timestamptz NOT NULL
        );
        CREATE INDEX ON webapp.transfers (sender_id, created_at);
        CREATE INDEX ON webapp.transfers (recipient_id, created_at);
        CREATE VIEW webapp.transfer_details AS
        SELECT t.id, t.amount, t.created_at, s.id AS sender_id, s.email AS sender_email,
            r.id AS recipient_id, r.email AS recipient_email
        FROM webapp.transfers t
        JOIN webapp.users s ON s.id = t.sender_id
        JOIN webapp.users r ON r.id = t.recipient_id;
        CREATE TABLE webapp.activity (
            id text PRIMARY KEY,
            user_id uuid NOT NULL REFERENCES webapp.users,
            text text NOT NULL,
            created_at timestamptz NOT NULL
        );
        CREATE INDEX ON webapp.activity (user_id, created_at);
        """,
    ),
)


# ── Dependencies ──────────────────────────────────────────
# The pool lives while the application runs, and each transaction takes its own connection from it.
@dependency
async def pool(settings: Settings) -> AsyncGenerator[Pool]:
    async with create_pool(settings.database_url) as pool:
        yield pool


# ── Users ─────────────────────────────────────────────────
# The id of the user comes from the id of the effect, so a retry finds the user its first attempt created
# and tells it apart from a taken email.
@effect_handler
async def handle_create_user(connection: Connection, effect: CreateUserEffect, context: EffectContext) -> User:
    user_id = uuid5(_USER_ID_NAMESPACE, context.effect_id)
    await connection.execute(
        "INSERT INTO webapp.users (id, email, password_digest, password_salt, balance)"
        " VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        user_id,
        effect.email,
        effect.password.digest,
        effect.password.salt,
        INITIAL_BALANCE,
    )
    row = await connection.fetchrow("SELECT id, email, balance FROM webapp.users WHERE id = $1", user_id)
    if row is None:
        raise EmailTakenError(effect.email)
    return User(**row)


@effect_handler
async def handle_get_user(connection: Connection, effect: GetUserEffect) -> User:
    # A session refers to its user, so a guard always finds it.
    [row] = await connection.fetch("SELECT id, email, balance FROM webapp.users WHERE id = $1", effect.user_id)
    return User(**row)


@effect_handler
async def handle_find_user(connection: Connection, effect: FindUserEffect) -> User | None:
    row = await connection.fetchrow("SELECT id, email, balance FROM webapp.users WHERE email = $1", effect.email)
    return None if row is None else User(**row)


@effect_handler
async def handle_find_credentials(connection: Connection, effect: FindCredentialsEffect) -> Credentials | None:
    row = await connection.fetchrow(
        "SELECT id, password_digest, password_salt FROM webapp.users WHERE email = $1",
        effect.email,
    )
    if row is None:
        return None
    return Credentials(
        user_id=row["id"],
        password=PasswordHash(digest=row["password_digest"], salt=row["password_salt"]),
    )


# ── Sessions ──────────────────────────────────────────────
@effect_handler
async def handle_create_session(connection: Connection, effect: CreateSessionEffect) -> None:
    session = effect.session
    await connection.execute(
        "INSERT INTO webapp.sessions (token_hash, user_id, expires_at) VALUES ($1, $2, $3)",
        session.token_hash,
        session.user_id,
        session.expires_at,
    )


@effect_handler
async def handle_find_session(connection: Connection, effect: FindSessionEffect) -> Session | None:
    row = await connection.fetchrow(
        "SELECT token_hash, user_id, expires_at FROM webapp.sessions WHERE token_hash = $1",
        effect.token_hash,
    )
    return None if row is None else Session(**row)


@effect_handler
async def handle_delete_session(connection: Connection, effect: DeleteSessionEffect) -> None:
    await connection.execute("DELETE FROM webapp.sessions WHERE token_hash = $1", effect.token_hash)


# ── Transfers ─────────────────────────────────────────────
# A retry repeats the effect with the same id, so the money moves only with the first record.
@effect_handler
async def handle_record_transfer(
    connection: Connection,
    effect: RecordTransferEffect,
    context: EffectContext,
) -> Transfer:
    recorded_id = await connection.fetchval(
        "INSERT INTO webapp.transfers (id, sender_id, recipient_id, amount, created_at)"
        " VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING RETURNING id",
        context.effect_id,
        effect.sender.id,
        effect.recipient.id,
        effect.amount,
        effect.created_at,
    )
    if recorded_id is None:
        [row] = await connection.fetch("SELECT * FROM webapp.transfer_details WHERE id = $1", context.effect_id)
        return _transfer(row)
    await _move_money(connection, effect)
    return Transfer(
        id=recorded_id,
        sender=effect.sender,
        recipient=effect.recipient,
        amount=effect.amount,
        created_at=effect.created_at,
    )


async def _move_money(connection: Connection, effect: RecordTransferEffect) -> None:
    # Locking both users in one order keeps opposite transfers from a deadlock.
    await connection.execute(
        "SELECT FROM webapp.users WHERE id IN ($1, $2) ORDER BY id FOR UPDATE",
        effect.sender.id,
        effect.recipient.id,
    )
    withdrawn = await connection.execute(
        "UPDATE webapp.users SET balance = balance - $2 WHERE id = $1 AND balance >= $2",
        effect.sender.id,
        effect.amount,
    )
    if withdrawn == "UPDATE 0":
        raise InsufficientFundsError
    await connection.execute(
        "UPDATE webapp.users SET balance = balance + $2 WHERE id = $1",
        effect.recipient.id,
        effect.amount,
    )


@effect_handler
async def handle_list_transfers(connection: Connection, effect: ListTransfersEffect) -> Sequence[Transfer]:
    rows = await connection.fetch(
        "SELECT * FROM webapp.transfer_details WHERE $1 IN (sender_id, recipient_id) ORDER BY created_at DESC",
        effect.user_id,
    )
    return [_transfer(row) for row in rows]


def _transfer(row: Record) -> Transfer:
    return Transfer(
        id=row["id"],
        sender=Participant(id=row["sender_id"], email=row["sender_email"]),
        recipient=Participant(id=row["recipient_id"], email=row["recipient_email"]),
        amount=row["amount"],
        created_at=row["created_at"],
    )


# ── Activity ──────────────────────────────────────────────
@effect_handler
async def handle_record_activity(connection: Connection, effect: RecordActivityEffect, context: EffectContext) -> None:
    await connection.execute(
        "INSERT INTO webapp.activity (id, user_id, text, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING",
        context.effect_id,
        effect.user_id,
        effect.activity.text,
        effect.activity.created_at,
    )


@effect_handler
async def handle_list_activity(connection: Connection, effect: ListActivityEffect) -> Sequence[Activity]:
    rows = await connection.fetch(
        "SELECT text, created_at FROM webapp.activity WHERE user_id = $1 ORDER BY created_at DESC",
        effect.user_id,
    )
    return [Activity(**row) for row in rows]
