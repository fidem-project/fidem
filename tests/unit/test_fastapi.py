from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field, replace
from http import HTTPStatus
from typing import Annotated, Final

import pytest
from fastapi import APIRouter, Depends, FastAPI, Form, UploadFile
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from httpx import ASGITransport, AsyncClient

from fidem import (
    Command,
    EnvironmentNotStartedError,
    Fidem,
    MessageContext,
    Query,
    command,
    command_handler,
    guard,
    guard_input,
    query_handler,
)
from fidem.ext.fastapi import Handle, handle_dependency, lifespan


@guard_input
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
def remember(command: RememberCommand, context: MessageContext) -> str:
    return context.message_id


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
@router.put("/memories")
@router.post("/notes")
async def post_memory(command: RememberCommand, handle: HandleDep) -> str:
    return await handle(command)


@router.post("/custom-header-memories")
async def post_custom_header_memory(command: RememberCommand, handle: CustomHeaderHandleDep) -> str:
    return await handle(command)


@router.post("/form-memories")
async def post_form_memory(text: Annotated[str, Form()], handle: HandleDep) -> str:
    return await handle(RememberCommand(text))


@dataclass(frozen=True, slots=True)
class Upload:
    message_id: str
    content: str


@router.post("/uploads")
async def post_upload(file: UploadFile, handle: HandleDep) -> Upload:
    message_id = await handle(RememberCommand("upload"))
    return Upload(message_id=message_id, content=(await file.read()).decode())


@router.get("/ping")
async def get_ping(handle: NoInputsHandleDep) -> str:
    return await handle(PingQuery())


def create_app() -> FastAPI:
    fidem = Fidem(definitions=[Token, current_user, greet, remember, ping])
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


KEY: Final = {"Idempotency-Key": "1"}


@dataclass(frozen=True, slots=True)
class MemoryRequest:
    method: str = "POST"
    path: str = "/memories"
    text: str = "milk"
    headers: Mapping[str, str] = field(default_factory=dict)
    form: bool = False


async def remember_with(client: AsyncClient, request: MemoryRequest) -> str:
    """Returns the message id of the operation that the request ran."""
    body = {"text": request.text}
    response = await client.request(
        request.method,
        request.path,
        data=body if request.form else None,
        json=None if request.form else body,
        headers=request.headers,
    )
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
        "memory_request",
        [
            pytest.param(MemoryRequest(headers=KEY), id="default header"),
            pytest.param(
                MemoryRequest(path="/custom-header-memories", headers={"X-Request-Id": "1"}),
                id="custom header",
            ),
            pytest.param(MemoryRequest(path="/form-memories", headers=KEY, form=True), id="form"),
        ],
    )
    async def test_retry_with_the_same_key_gets_the_same_message_id(
        self,
        client: AsyncClient,
        memory_request: MemoryRequest,
    ) -> None:
        first = await remember_with(client, memory_request)
        retry = await remember_with(client, memory_request)

        assert retry == first

    @pytest.mark.parametrize(
        "other",
        [
            pytest.param(MemoryRequest(method="PUT", headers=KEY), id="another method"),
            pytest.param(MemoryRequest(path="/notes", headers=KEY), id="another path"),
            pytest.param(MemoryRequest(path="/memories?list=home", headers=KEY), id="another query"),
            pytest.param(MemoryRequest(headers={**KEY, "Authorization": "Bearer bob"}), id="another authorization"),
            pytest.param(MemoryRequest(headers={"Idempotency-Key": "2"}), id="another key"),
            pytest.param(MemoryRequest(text="bread", headers=KEY), id="another body"),
        ],
    )
    async def test_another_request_with_a_key_gets_another_message_id(
        self,
        client: AsyncClient,
        other: MemoryRequest,
    ) -> None:
        first = await remember_with(client, MemoryRequest(headers=KEY))

        assert await remember_with(client, other) != first

    async def test_requests_without_a_key_get_random_message_ids(self, client: AsyncClient) -> None:
        first = await remember_with(client, MemoryRequest())
        second = await remember_with(client, MemoryRequest())

        assert second != first

    async def test_another_form_gets_another_message_id(self, client: AsyncClient) -> None:
        form = MemoryRequest(path="/form-memories", headers=KEY, form=True)

        first = await remember_with(client, form)
        other = await remember_with(client, replace(form, text="bread"))

        assert other != first

    async def test_retried_upload_gets_the_same_message_id_and_the_whole_file(self, client: AsyncClient) -> None:
        files = {"file": ("list.txt", b"milk")}

        first = await upload_with(client, files)
        retry = await upload_with(client, files)

        assert retry == first
        assert retry.content == "milk"

    @pytest.mark.parametrize(
        "other_file",
        [
            pytest.param(("list.txt", b"bread"), id="another content"),
            pytest.param(("other.txt", b"milk"), id="another name"),
        ],
    )
    async def test_another_file_gets_another_message_id(
        self,
        client: AsyncClient,
        other_file: tuple[str, bytes],
    ) -> None:
        first = await upload_with(client, {"file": ("list.txt", b"milk")})

        other = await upload_with(client, {"file": other_file})

        assert other.message_id != first.message_id


async def upload_with(client: AsyncClient, files: Mapping[str, tuple[str, bytes]]) -> Upload:
    response = await client.post("/uploads", files=files, headers=KEY)
    assert response.status_code == HTTPStatus.OK, response.text
    return Upload(**response.json())
