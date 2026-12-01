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
from typing import Annotated, Protocol

from fastapi import Depends, FastAPI, Header, Request

from fidem import Command, Fidem, Query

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

    The idempotency header is the seed of the message id, so a retry with the same key runs as the same operation.
    The client keeps the key globally unique, for example a UUID: another request with the same key, even from
    another client, repeats the operation of the key. A request without the header gets a random message id,
    an empty header gets 422.
    """
    collect_inputs = reduce(_with_input, inputs, _no_inputs)

    async def dependency(
        request: Request,
        collected_inputs: Annotated[_Inputs, Depends(collect_inputs)],
        idempotency_key: Annotated[str | None, Header(alias=idempotency_header, min_length=1)] = None,
    ) -> Handle:
        fidem: Fidem = request.app.state.fidem

        async def handle[ResultT](message: Command[ResultT] | Query[ResultT]) -> ResultT:
            return await fidem.handle(message, *collected_inputs, message_id=idempotency_key)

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
