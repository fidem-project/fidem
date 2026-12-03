from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from http import HTTPStatus
from typing import Annotated, Final

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from httpx import ASGITransport, AsyncClient, Response

from fidem import (
    Command,
    EnvironmentNotStartedError,
    MessageId,
    Query,
    command,
    command_handler,
    guard,
    guard_input,
    query,
    query_handler,
)
from fidem.core._ids import message_id_from_key
from fidem.ext.fastapi import Handle, handle_dependency, lifespan
from tests.applications import make_fidem


@guard_input("token")
@dataclass(frozen=True, slots=True)
class Token:
    raw: str | None


@dataclass(frozen=True, slots=True)
class User:
    name: str


class NotLoggedInError(Exception):
    pass


@guard
def current_user(token: Token) -> User:
    if token.raw is None:
        raise NotLoggedInError
    return User(token.raw)


@command("greet")
@dataclass(frozen=True, slots=True)
class GreetCommand(Command[str]):
    pass


@command_handler
def greet(command: GreetCommand, user: User) -> str:
    return f"Hello, {user.name}"


@command("remember")
@dataclass(frozen=True, slots=True)
class RememberCommand(Command[str]):
    text: str


@command_handler
def remember(command: RememberCommand, message_id: MessageId) -> str:
    return message_id


@query("ping")
@dataclass(frozen=True, slots=True)
class PingQuery(Query[str]):
    pass


@query_handler
def ping(query: PingQuery) -> str:
    return "pong"


_bearer: Final = HTTPBearer(auto_error=False)


async def token(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)]) -> Token:
    return Token(None if credentials is None else credentials.credentials)


HandleDep = Annotated[Handle, Depends(handle_dependency(token))]
CustomHeaderHandleDep = Annotated[Handle, Depends(handle_dependency(token, idempotency_header="X-Request-Id"))]
NoInputsHandleDep = Annotated[Handle, Depends(handle_dependency())]

router: Final = APIRouter()


@router.post("/greetings")
async def post_greeting(handle: HandleDep) -> str:
    return await handle(GreetCommand())


@router.post("/memories")
async def post_memory(command: RememberCommand, handle: HandleDep) -> str:
    return await handle(command)


@router.post("/custom-header-memories")
async def post_custom_header_memory(command: RememberCommand, handle: CustomHeaderHandleDep) -> str:
    return await handle(command)


@router.get("/ping")
async def get_ping(handle: NoInputsHandleDep) -> str:
    return await handle(PingQuery())


def create_app() -> FastAPI:
    fidem = make_fidem(definitions=[Token, current_user, greet, remember, ping])
    app = FastAPI(lifespan=lifespan(fidem))
    app.include_router(router)
    return app


def client_of(app: FastAPI) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app), base_url="http://test")


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    app = create_app()
    async with app.router.lifespan_context(app), client_of(app) as client:
        yield client


KEY: Final = "0b9c4e1a-5f2d-4c8e-9a7b-3d6f1e2c8a40"


async def post_memory_with(client: AsyncClient, path: str, headers: Mapping[str, str]) -> Response:
    return await client.post(path, json={"text": "milk"}, headers=headers)


async def message_id_of(client: AsyncClient, path: str = "/memories", headers: Mapping[str, str] | None = None) -> str:
    """Returns the message id of the operation that the request ran."""
    response = await post_memory_with(client, path, headers or {})
    assert response.status_code == HTTPStatus.OK, response.text
    return response.json()


class TestLifespan:
    async def test_runs_fidem_while_the_application_runs(self, client: AsyncClient) -> None:
        response = await client.get("/ping")

        assert response.json() == "pong"

    async def test_stops_fidem_with_the_application(self) -> None:
        app = create_app()
        async with app.router.lifespan_context(app):
            pass

        async with client_of(app) as client:
            with pytest.raises(EnvironmentNotStartedError):
                await client.get("/ping")


class TestInputs:
    async def test_input_from_a_dependency_reaches_the_guard(self, client: AsyncClient) -> None:
        response = await client.post("/greetings", headers={"Authorization": "Bearer alice"})

        assert response.json() == "Hello, alice"

    async def test_guard_decides_on_a_missing_token(self, client: AsyncClient) -> None:
        with pytest.raises(NotLoggedInError):
            await client.post("/greetings")

    async def test_security_scheme_of_an_input_is_in_openapi(self, client: AsyncClient) -> None:
        response = await client.get("/openapi.json")

        assert response.json()["components"]["securitySchemes"] == {"HTTPBearer": {"type": "http", "scheme": "bearer"}}


class TestMessageId:
    @pytest.mark.parametrize(
        ("path", "header"),
        [
            pytest.param("/memories", "Idempotency-Key", id="default header"),
            pytest.param("/custom-header-memories", "X-Request-Id", id="custom header"),
        ],
    )
    async def test_key_is_the_seed_of_the_message_id(self, client: AsyncClient, path: str, header: str) -> None:
        message_id = await message_id_of(client, path, {header: KEY})

        assert message_id == message_id_from_key(KEY)

    async def test_requests_without_a_key_get_random_message_ids(self, client: AsyncClient) -> None:
        first = await message_id_of(client)
        second = await message_id_of(client)

        assert second != first

    async def test_empty_key_is_rejected(self, client: AsyncClient) -> None:
        response = await post_memory_with(client, "/memories", {"Idempotency-Key": ""})

        assert response.status_code == HTTPStatus.UNPROCESSABLE_CONTENT
