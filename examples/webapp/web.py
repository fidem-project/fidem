"""The HTTP API of the wallets on FastAPI.

The web layer only turns requests into messages: the commands are the bodies, the token and the idempotency key
come from the headers. The process writes events to the outbox, and the worker dispatches them.
"""

from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from hashlib import sha256
from http import HTTPStatus
from typing import Annotated, Final

from fastapi import APIRouter, Depends, FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from examples.webapp.application import create_fidem
from examples.webapp.domain import Activity, AuthenticationError, ConflictError, NotFoundError, Transfer, User
from examples.webapp.logic import (
    AccessToken,
    ListActivityQuery,
    ListTransfersQuery,
    LogInCommand,
    LogOutCommand,
    MeQuery,
    RegisterUserCommand,
    SessionToken,
    TransferCommand,
)
from examples.webapp.settings import Settings
from fidem import Command, Fidem, Query
from fidem.asyncpg import AsyncpgOutbox

__all__ = [
    "create_app",
]

_router: Final = APIRouter()
_bearer: Final = HTTPBearer(auto_error=False)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Runs with `uvicorn --factory`, so the settings are read on start and not on import."""
    # A web process only writes events, so the dispatcher does not run in it.
    fidem = create_fidem(settings or Settings.from_environ(), AsyncpgOutbox().writer)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        async with fidem:
            yield

    app = FastAPI(title="Wallets", lifespan=lifespan)
    app.state.fidem = fidem
    app.include_router(_router)
    app.add_exception_handler(
        AuthenticationError,
        _error_handler(HTTPStatus.UNAUTHORIZED, headers={"WWW-Authenticate": "Bearer"}),
    )
    app.add_exception_handler(NotFoundError, _error_handler(HTTPStatus.NOT_FOUND))
    app.add_exception_handler(ConflictError, _error_handler(HTTPStatus.CONFLICT))
    return app


def _error_handler(
    status: HTTPStatus,
    *,
    headers: Mapping[str, str] | None = None,
) -> Callable[[Request, Exception], Awaitable[Response]]:
    async def handle(request: Request, exc: Exception) -> Response:
        return JSONResponse({"detail": str(exc)}, status_code=status, headers=headers)

    return handle


# ── Gateway ───────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class _Gateway:
    """Passes the messages of one request to fidem with its token and message id."""

    fidem: Fidem
    token: AccessToken
    message_id: str | None

    async def handle[ResultT](self, message: Command[ResultT] | Query[ResultT]) -> ResultT:
        # Every message gets the token, the operations that need no user ignore it.
        return await self.fidem.handle(message, self.token, message_id=self.message_id)


async def _gateway(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
    idempotency_key: Annotated[str | None, Header()] = None,
) -> _Gateway:
    token = None if credentials is None else credentials.credentials
    message_id = None if idempotency_key is None else await _message_id(request, token, idempotency_key)
    fidem: Fidem = request.app.state.fidem
    return _Gateway(fidem=fidem, token=AccessToken(token), message_id=message_id)


async def _message_id(request: Request, token: str | None, idempotency_key: str) -> str:
    """A retry of the same request gets the same message id.

    The id covers the token and the body besides the key, so two clients that happen to send one key start different
    operations instead of getting the result of someone else's. A key reused with another body also starts a new
    operation, while APIs like Stripe reject such a request.
    """
    parts = (request.method, request.url.path, token or "", idempotency_key)
    return sha256(b"\0".join([*(part.encode() for part in parts), await request.body()])).hexdigest()


_GatewayDep = Annotated[_Gateway, Depends(_gateway)]


# ── Routes ────────────────────────────────────────────────
@_router.post("/users", status_code=HTTPStatus.CREATED)
async def register_user(command: RegisterUserCommand, gateway: _GatewayDep) -> User:
    return await gateway.handle(command)


@_router.post("/sessions", status_code=HTTPStatus.CREATED)
async def log_in(command: LogInCommand, gateway: _GatewayDep) -> SessionToken:
    return await gateway.handle(command)


@_router.delete("/sessions/current", status_code=HTTPStatus.NO_CONTENT)
async def log_out(gateway: _GatewayDep) -> None:
    await gateway.handle(LogOutCommand())


@_router.get("/me")
async def me(gateway: _GatewayDep) -> User:
    return await gateway.handle(MeQuery())


@_router.post("/transfers", status_code=HTTPStatus.CREATED)
async def transfer(command: TransferCommand, gateway: _GatewayDep) -> Transfer:
    return await gateway.handle(command)


@_router.get("/transfers")
async def list_transfers(gateway: _GatewayDep) -> Sequence[Transfer]:
    return await gateway.handle(ListTransfersQuery())


@_router.get("/activity")
async def list_activity(gateway: _GatewayDep) -> Sequence[Activity]:
    return await gateway.handle(ListActivityQuery())
