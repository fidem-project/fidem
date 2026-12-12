"""The execution of commands and queries for the dashboard: the agent checks the request, calls `handle` as a client
of the application and encodes the answer with the serializer of the application."""

from collections.abc import Collection, Mapping
from json import loads
from logging import getLogger
from typing import Any, Final

from fidem.core import (
    DependencyKey,
    DeserializationError,
    Environment,
    HandlerModel,
    JsonValue,
    MessageDef,
    SerializationError,
    Serializer,
    UnsupportedTypeError,
)
from fidem.ext.dashboard.manifest import result_codec, serializer_error
from fidem.ext.dashboard.operations import OperationFeed, describe_error
from fidem.ext.dashboard.protocol import (
    EXECUTION_NOT_ALLOWED,
    INVALID_PARAMS,
    MESSAGE_NOT_FOUND,
    OPERATION_FAILED,
    ExecuteParams,
    ExecuteResult,
    OperationFailure,
)

__all__ = [
    "MAX_RESULT_SIZE",
    "ExecutionError",
    "Executor",
]

_logger = getLogger(__name__)

MAX_RESULT_SIZE: Final = 1024 * 1024
"""The longest JSON of a result the agent sends, in bytes: a message over 16 MiB makes the server close the
connection, and the metrics and the subscriptions would stop with it."""


class ExecutionError(Exception):
    """The error of the answer to `execute`: a refusal before the operation starts or an exception of the operation."""

    def __init__(self, code: int, message: str, data: OperationFailure | None = None) -> None:
        super().__init__(message)
        self.code: Final = code
        self.data: Final = data


class Executor:
    """Runs the commands and the queries the dashboard asks for, the guards check them as for any client.

    The checks of the request come before `handle`, so an exception of `handle` is always one of the operation.
    """

    def __init__(self, *, environment: Environment, serializer: Serializer, feed: OperationFeed, allowed: bool) -> None:
        self._environment: Final = environment
        self._serializer: Final = serializer
        self._feed: Final = feed
        self._allowed: Final = allowed
        engine = environment.model.operation_engine
        self._messages: Final[Mapping[tuple[str, int], HandlerModel[MessageDef[Any]]]] = {
            (message.definition.name, message.definition.version): message for message in engine.messages
        }
        self._inputs: Final[Mapping[str, DependencyKey]] = {key.name: key for key in engine.inputs}

    async def execute(self, params: JsonValue) -> ExecuteResult:
        """Writes each request to the log without the message and the inputs: they may hold tokens and passwords."""
        try:
            result = await self._execute(params)
        except ExecutionError as error:
            if error.data is None:
                _log(params, None, f"refused with the error {error.code}")
            else:
                _log(params, error.data["message_id"], f"failed with {error.data['type']}")
            raise
        _log(params, result["message_id"], "succeeded")
        return result

    async def _execute(self, params: JsonValue) -> ExecuteResult:
        if not self._allowed:
            raise ExecutionError(EXECUTION_NOT_ALLOWED, "Execution not allowed")
        request = _parse(params)
        handler = self._messages.get((request["name"], request["version"]))
        if handler is None:
            raise ExecutionError(MESSAGE_NOT_FOUND, "Message not found")
        self._check_inputs(handler, request["inputs"].keys())
        message_type = handler.definition.message_type
        message = self._decode("the message", message_type, request["message"])
        inputs = [
            self._decode(f"the input {name}", self._inputs[name].type, value)
            for name, value in request["inputs"].items()
        ]
        with self._feed.track() as operation:
            try:
                result = await self._environment.handle(message, *inputs, message_id=request.get("idempotency_key"))
            except Exception as error:
                failure = OperationFailure(
                    **describe_error(error),
                    message_id=operation.message_id,
                    operation=operation.id,
                )
                raise ExecutionError(OPERATION_FAILED, f"Operation failed: {failure['type']}", failure) from error
        if operation.id is None or operation.message_id is None:
            raise RuntimeError("The feed of operations did not see the operation it tracks")
        encoded, result_error = self._encode(message_type, result)
        return ExecuteResult(
            result=encoded,
            result_error=result_error,
            message_id=operation.message_id,
            operation=operation.id,
        )

    def _check_inputs(self, handler: HandlerModel[MessageDef[Any]], names: Collection[str]) -> None:
        given = set(names)
        declared = given & self._inputs.keys()
        needed = {key.name for key in handler.inputs}
        problems = {
            "unknown inputs": given - declared,
            "inputs the operation does not need": declared - needed,
            "missing inputs": needed - given,
        }
        reasons = [f"{problem}: {', '.join(sorted(inputs))}" for problem, inputs in problems.items() if inputs]
        if reasons:
            raise _invalid_params("; ".join(reasons))

    def _decode(self, subject: str, type_: object, data: JsonValue) -> Any:
        try:
            codec = self._serializer.codec(type_)
        except UnsupportedTypeError as error:
            raise _invalid_params(f"the serializer has no codec of {subject}: {serializer_error(error)}") from error
        try:
            return codec.from_json_value(data)
        except DeserializationError as error:
            raise _invalid_params(f"{subject}: {serializer_error(error)}") from error

    def _encode(self, message_type: type[Any], result: object) -> tuple[JsonValue, str | None]:
        """The result in JSON, or `None` and the reason: the command already ran, so this is no error."""
        codec = result_codec(self._serializer, message_type)
        if isinstance(codec, str):
            return None, codec
        try:
            data = codec.to_json(result)
        except SerializationError as error:
            return None, serializer_error(error)
        if len(data) > MAX_RESULT_SIZE:
            return None, f"The JSON of the result is {len(data)} bytes, longer than {MAX_RESULT_SIZE}"
        return loads(data), None


def _parse(params: JsonValue) -> ExecuteParams:
    match params:
        case {
            "name": str(name),
            "version": int(version),
            "message": dict() as message,
            "inputs": dict() as inputs,
        } if not isinstance(version, bool):
            idempotency_key = params.get("idempotency_key")
        case _:
            raise _invalid_params("execute takes the name, the version, the message and the inputs")
    if idempotency_key is not None and not isinstance(idempotency_key, str):
        raise _invalid_params("the idempotency key is not a string")
    if idempotency_key == "":
        raise _invalid_params("the idempotency key is empty")
    request = ExecuteParams(name=name, version=version, message=message, inputs=inputs)
    if idempotency_key is not None:
        request["idempotency_key"] = idempotency_key
    return request


def _invalid_params(reason: str) -> ExecutionError:
    return ExecutionError(INVALID_PARAMS, f"Invalid params: {reason}")


def _log(params: JsonValue, message_id: str | None, outcome: str) -> None:
    match params:
        case {"name": str(name), "version": int(version)}:
            address = f"{name} version {version}"
        case _:
            address = "an invalid request"
    _logger.info("The dashboard executed %s, message id %s: %s", address, message_id, outcome)
