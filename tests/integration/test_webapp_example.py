from asyncio import sleep, timeout
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from asyncpg import Pool
from httpx import ASGITransport, AsyncClient

from examples.webapp.application import create_fidem
from examples.webapp.postgres import WEBAPP_SECTION
from examples.webapp.settings import Settings
from examples.webapp.web import create_app
from fidem.ext.asyncpg import OUTBOX_SECTION, AsyncpgOutbox, migrate

pytestmark = [
    pytest.mark.asyncio(loop_scope="session"),
    # The first test also waits for the container to start, possibly after pulling its image.
    pytest.mark.timeout(60),
]

PASSWORD = "correct horse"


@dataclass(frozen=True, slots=True)
class LoggedIn:
    email: str
    headers: Mapping[str, str]


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def client(pool: Pool, postgres_dsn: str) -> AsyncIterator[AsyncClient]:
    """The web application with the worker in the same process, like two processes on one database.

    Tests share them, because each test registers users with emails of its own.
    """
    await migrate(pool, [OUTBOX_SECTION, WEBAPP_SECTION])
    settings = Settings(database_url=postgres_dsn)
    app = create_app(settings)
    async with (
        app.router.lifespan_context(app),
        create_fidem(settings, AsyncpgOutbox(), role="worker"),
        AsyncClient(transport=ASGITransport(app), base_url="http://webapp") as client,
    ):
        yield client


def new_email() -> str:
    return f"{uuid4()}@example.com"


async def register(client: AsyncClient, email: str) -> Any:
    response = await client.post("/users", json={"email": email, "password": PASSWORD})
    assert response.status_code == HTTPStatus.CREATED, response.text
    return response.json()


async def log_in(client: AsyncClient, email: str) -> LoggedIn:
    response = await client.post("/sessions", json={"email": email, "password": PASSWORD})
    assert response.status_code == HTTPStatus.CREATED, response.text
    return LoggedIn(email=email, headers={"Authorization": f"Bearer {response.json()['token']}"})


async def register_and_log_in(client: AsyncClient) -> LoggedIn:
    email = new_email()
    await register(client, email)
    return await log_in(client, email)


async def balance(client: AsyncClient, user: LoggedIn) -> str:
    response = await client.get("/me", headers=user.headers)
    assert response.status_code == HTTPStatus.OK, response.text
    return response.json()["balance"]


async def transfer(
    client: AsyncClient,
    sender: LoggedIn,
    recipient_email: str,
    amount: str,
    idempotency_key: str | None = None,
) -> Any:
    headers = dict(sender.headers)
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    return await client.post(
        "/transfers",
        json={"recipient_email": recipient_email, "amount": amount},
        headers=headers,
    )


async def test_registered_user_gets_the_initial_balance(client: AsyncClient) -> None:
    email = new_email()

    user = await register(client, email)

    assert (user["email"], user["balance"]) == (email, "100")


async def test_email_is_taken_in_any_case(client: AsyncClient) -> None:
    email = new_email()
    await register(client, email)

    response = await client.post("/users", json={"email": email.upper(), "password": PASSWORD})

    assert response.status_code == HTTPStatus.CONFLICT


async def test_retried_registration_returns_the_same_user(client: AsyncClient) -> None:
    body = {"email": new_email(), "password": PASSWORD}
    headers = {"Idempotency-Key": uuid4().hex}

    first = await client.post("/users", json=body, headers=headers)
    retry = await client.post("/users", json=body, headers=headers)

    assert retry.status_code == HTTPStatus.CREATED
    assert retry.json() == first.json()


async def test_wrong_password_is_unauthorized(client: AsyncClient) -> None:
    email = new_email()
    await register(client, email)

    response = await client.post("/sessions", json={"email": email, "password": "wrong password"})

    assert response.status_code == HTTPStatus.UNAUTHORIZED


async def test_request_without_token_is_unauthorized(client: AsyncClient) -> None:
    response = await client.get("/me")

    assert response.status_code == HTTPStatus.UNAUTHORIZED
    assert response.headers["WWW-Authenticate"] == "Bearer"


async def test_token_is_unauthorized_after_log_out(client: AsyncClient) -> None:
    user = await register_and_log_in(client)

    response = await client.delete("/sessions/current", headers=user.headers)

    assert response.status_code == HTTPStatus.NO_CONTENT
    assert (await client.get("/me", headers=user.headers)).status_code == HTTPStatus.UNAUTHORIZED


async def test_expired_session_is_unauthorized(client: AsyncClient, pool: Pool) -> None:
    user = await register_and_log_in(client)
    await pool.execute(
        "UPDATE webapp.sessions SET expires_at = now() - interval '1 second'"
        " WHERE user_id = (SELECT id FROM webapp.users WHERE email = $1)",
        user.email,
    )

    response = await client.get("/me", headers=user.headers)

    assert response.status_code == HTTPStatus.UNAUTHORIZED


async def test_transfer_moves_the_money(client: AsyncClient) -> None:
    sender = await register_and_log_in(client)
    recipient = await register_and_log_in(client)

    response = await transfer(client, sender, recipient.email, "30")

    assert response.status_code == HTTPStatus.CREATED, response.text
    assert (await balance(client, sender), await balance(client, recipient)) == ("70", "130")


async def test_retried_transfer_moves_the_money_once(client: AsyncClient) -> None:
    sender = await register_and_log_in(client)
    recipient = await register_and_log_in(client)

    idempotency_key = uuid4().hex

    first = await transfer(client, sender, recipient.email, "30", idempotency_key=idempotency_key)
    retry = await transfer(client, sender, recipient.email, "30", idempotency_key=idempotency_key)

    assert retry.json() == first.json()
    assert (await balance(client, sender), await balance(client, recipient)) == ("70", "130")


@pytest.mark.parametrize(
    ("amount", "recipient_found", "status"),
    [
        pytest.param("1000", True, HTTPStatus.CONFLICT, id="insufficient funds"),
        pytest.param("30", False, HTTPStatus.NOT_FOUND, id="unknown recipient"),
    ],
)
async def test_rejected_transfer_keeps_the_balance(
    client: AsyncClient,
    amount: str,
    recipient_found: bool,
    status: HTTPStatus,
) -> None:
    sender = await register_and_log_in(client)
    recipient_email = (await register_and_log_in(client)).email if recipient_found else new_email()

    response = await transfer(client, sender, recipient_email, amount)

    assert response.status_code == status
    assert await balance(client, sender) == "100"


async def test_worker_delivers_the_transfer_to_its_handlers(client: AsyncClient, pool: Pool) -> None:
    sender = await register_and_log_in(client)
    recipient = await register_and_log_in(client)

    transfer_id = (await transfer(client, sender, recipient.email, "30")).json()["id"]

    assert await wait_for_deliveries(pool, transfer_id) == [("notify_recipient", "done"), ("record_activity", "done")]
    assert await activity(client, sender) == [f"Sent 30 to {recipient.email}"]
    assert await activity(client, recipient) == [f"Received 30 from {sender.email}"]


async def wait_for_deliveries(pool: Pool, transfer_id: str) -> Sequence[tuple[str, str]]:
    """Polls the outbox until no delivery of the transfer is pending."""
    async with timeout(10):
        while True:
            rows = await pool.fetch(
                "SELECT handler, status::text FROM fidem.outbox WHERE payload->'transfer'->>'id' = $1 ORDER BY handler",
                transfer_id,
            )
            deliveries = [(row["handler"], row["status"]) for row in rows]
            if deliveries and all(status != "pending" for _, status in deliveries):
                return deliveries
            await sleep(0.05)


async def activity(client: AsyncClient, user: LoggedIn) -> Sequence[str]:
    response = await client.get("/activity", headers=user.headers)
    assert response.status_code == HTTPStatus.OK, response.text
    return [entry["text"] for entry in response.json()]
