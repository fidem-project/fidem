"""Runs an application on fidem in FastAPI: starts it with the application and passes it the messages of requests.

app = FastAPI(lifespan=lifespan(fidem))
HandleDep = Annotated[Handle, Depends(handle_dependency(access_token))]

@app.post("/users")
async def register_user(command: RegisterUserCommand, handle: HandleDep) -> User:
    return await handle(command)
"""

from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from functools import reduce
from hashlib import sha256
from typing import Annotated, Final, Protocol

from fastapi import Depends, FastAPI, Header, Request
from fastapi.datastructures import FormData

from fidem import Command, Fidem, MessageId, Query

__all__ = [
    "Handle",
    "handle_dependency",
    "lifespan",
]


def lifespan(fidem: Fidem) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    """The lifespan of the application that runs `fidem` while the application runs.

    An application with a lifespan of its own enters this one inside it: `async with lifespan(fidem)(app): ...`.
    """

    @asynccontextmanager
    async def run(app: FastAPI) -> AsyncGenerator[None]:
        async with fidem:
            # In the state of the application, because routers are declared before the application creates `fidem`.
            app.state.fidem = fidem
            yield

    return run


class Handle(Protocol):
    """Runs a command or a query of the request with its guard inputs and message id."""

    async def __call__[ResultT](self, message: Command[ResultT] | Query[ResultT]) -> ResultT: ...


type _Inputs = Sequence[object]


def handle_dependency(
    *inputs: Callable[..., object],
    idempotency_header: str = "Idempotency-Key",
) -> Callable[..., Awaitable[Handle]]:
    """A FastAPI dependency that gives a route its `Handle`.

    Each of `inputs` is a FastAPI dependency that returns a guard input, such as a token from a header. All inputs
    go to every message, the operations that need none ignore them.

    A request with the idempotency header gets a message id derived from the request and its `Authorization`
    header, so a retry of the same request runs as the same operation. A request without the header gets a random
    message id. What the id covers and misses is in the README, section "FastAPI".
    """
    collect_inputs = reduce(_with_input, inputs, _no_inputs)

    async def dependency(
        request: Request,
        collected_inputs: Annotated[_Inputs, Depends(collect_inputs)],
        idempotency_key: Annotated[str | None, Header(alias=idempotency_header)] = None,
    ) -> Handle:
        fidem: Fidem = request.app.state.fidem
        message_id = None if idempotency_key is None else await _message_id(request, idempotency_key)

        async def handle[ResultT](message: Command[ResultT] | Query[ResultT]) -> ResultT:
            return await fidem.handle(message, *collected_inputs, message_id=message_id)

        return handle

    return dependency


# FastAPI resolves a fixed set of parameters, so the inputs are collected by a chain of dependencies, one per input.
# The links are async, because FastAPI runs a sync dependency in a thread.
async def _no_inputs() -> _Inputs:
    return ()


def _with_input(
    collect: Callable[..., Awaitable[_Inputs]],
    input_: Callable[..., object],
) -> Callable[..., Awaitable[_Inputs]]:
    async def collect_with_input(
        collected: Annotated[_Inputs, Depends(collect)],
        value: Annotated[object, Depends(input_)],
    ) -> _Inputs:
        return (*collected, value)

    return collect_with_input


_FILE_CHUNK_SIZE: Final = 64 * 1024


class _Digest(Protocol):
    def update(self, data: bytes, /) -> None: ...


async def _message_id(request: Request, idempotency_key: str) -> MessageId:
    # Part by part, so the body is hashed without a copy.
    digest = sha256()
    for part in (
        request.method,
        request.url.path,
        request.url.query,
        request.headers.get("Authorization", ""),
        idempotency_key,
    ):
        _update(digest, part.encode())
    try:
        body = await request.body()
    except RuntimeError:
        # A route with a form reads the body with `request.form()`: it consumes the stream and keeps only the form.
        await _update_with_form(digest, await request.form())
    else:
        digest.update(body)
    return digest.hexdigest()


async def _update_with_form(digest: _Digest, form: FormData) -> None:
    for name, value in form.multi_items():
        _update(digest, name.encode())
        if isinstance(value, str):
            _update(digest, value.encode())
            continue
        _update(digest, (value.filename or "").encode())
        while chunk := await value.read(_FILE_CHUNK_SIZE):
            digest.update(chunk)
        digest.update(b"\0")
        # The route reads the file after the dependency.
        await value.seek(0)


def _update(digest: _Digest, part: bytes) -> None:
    digest.update(part)
    digest.update(b"\0")
