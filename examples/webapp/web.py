"""The HTTP API of the wallets on FastAPI.

The web layer only turns requests into messages: the commands are the bodies, the token and the idempotency key
come from the headers. The process writes events to the outbox, and the worker dispatches them.
"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from http import HTTPStatus
from typing import Annotated, Final

from fastapi import APIRouter, Depends, FastAPI, Request, Response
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
from fidem.ext.asyncpg import AsyncpgOutbox
from fidem.ext.fastapi import Handle, handle_dependency, lifespan

__all__ = [
    "create_app",
]

_router: Final = APIRouter()
_bearer: Final = HTTPBearer(auto_error=False)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Runs with `uvicorn --factory`, so the settings are read on start and not on import."""
    # A web process only writes events, so the dispatcher does not run in it.
    fidem = create_fidem(settings or Settings.from_environ(), AsyncpgOutbox().writer, role="web")
    app = FastAPI(title="Wallets", lifespan=lifespan(fidem))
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


async def _access_token(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> AccessToken:
    return AccessToken(None if credentials is None else credentials.credentials)


_HandleDep = Annotated[Handle, Depends(handle_dependency(_access_token))]


# ── Routes ────────────────────────────────────────────────
@_router.post("/users", status_code=HTTPStatus.CREATED)
async def register_user(command: RegisterUserCommand, handle: _HandleDep) -> User:
    return await handle(command)


@_router.post("/sessions", status_code=HTTPStatus.CREATED)
async def log_in(command: LogInCommand, handle: _HandleDep) -> SessionToken:
    return await handle(command)


@_router.delete("/sessions/current", status_code=HTTPStatus.NO_CONTENT)
async def log_out(handle: _HandleDep) -> None:
    await handle(LogOutCommand())


@_router.get("/me")
async def me(handle: _HandleDep) -> User:
    return await handle(MeQuery())


@_router.post("/transfers", status_code=HTTPStatus.CREATED)
async def transfer(command: TransferCommand, handle: _HandleDep) -> Transfer:
    return await handle(command)


@_router.get("/transfers")
async def list_transfers(handle: _HandleDep) -> Sequence[Transfer]:
    return await handle(ListTransfersQuery())


@_router.get("/activity")
async def list_activity(handle: _HandleDep) -> Sequence[Activity]:
    return await handle(ListActivityQuery())
