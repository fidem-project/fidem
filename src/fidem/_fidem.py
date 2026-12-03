from asyncio import CancelledError, current_task, get_running_loop
from collections.abc import Collection, Iterable, MutableMapping, MutableSequence, Sequence
from dataclasses import dataclass, field, replace
from logging import getLogger
from types import ModuleType, TracebackType
from typing import Any, Final, Self

from fidem._bundle import Definition, flatten
from fidem._decorators import (
    EffectMiddlewares,
    MessageMiddlewares,
    declared_definition,
    middleware_defs,
)
from fidem._dependencies import instance
from fidem._discovery import discover
from fidem._signals import StopSignals
from fidem.core.di.effects import EffectDependencyDef
from fidem.core.environment import ApplicationModel, EffectDef, EnvironmentImpl
from fidem.core.guards import GuardDef, GuardInputDef
from fidem.core.messages import Command, Query
from fidem.core.operation_engine.definitions import (
    AtomicCommandDef,
    CommandDef,
    EventDef,
    QueryDef,
    StagedCommandDef,
)
from fidem.core.operation_engine.engine import OperationEngineImpl
from fidem.core.operation_engine.errors import DuplicateEventDefError
from fidem.core.stdlib import STDLIB_EFFECT_DEFS
from fidem.errors import UnsupportedDefinitionError

__all__ = [
    "ApplicationInfo",
    "Fidem",
]

_logger = getLogger("fidem")

_APPLICATION_INFO_NAME: Final = "fidem.application"


@dataclass(frozen=True, slots=True)
class ApplicationInfo:
    """The application and the role of the process, `Fidem` puts it into the dependencies."""

    name: str
    version: str
    role: str
    """Tells apart the processes of one application that are made of different definitions, such as a web
    process and a worker."""


class Fidem:
    """An application on fidem: it runs commands and queries by the definitions it was given and discovered.

    `modules` are scanned with the submodules of their packages, `definitions` are given by hand, a bundle stands
    for its contents, an object found twice counts once. Middlewares run in the order of the list, the first one is the outermost.
    """

    def __init__(
        self,
        *,
        name: str,
        version: str,
        role: str,
        modules: Collection[ModuleType] = (),
        definitions: Collection[Definition] = (),
        middlewares: MessageMiddlewares = (),
        effect_middlewares: EffectMiddlewares = (),
        stdlib: bool = True,
    ) -> None:
        """`stdlib` adds the handlers of the effects of `fidem.core.stdlib`."""
        self._info: Final = ApplicationInfo(name=name, version=version, role=role)
        collected = _Definitions()
        collected.add_all(_unique(flatten([*definitions, *discover(modules)])))
        collected.add_all([instance(self._info, name=_APPLICATION_INFO_NAME)])
        if stdlib:
            collected.add_all(STDLIB_EFFECT_DEFS)
        self._environment: Final = EnvironmentImpl(
            operation_engine=OperationEngineImpl(
                command_defs=collected.command_defs,
                query_defs=collected.query_defs,
                event_defs=tuple(collected.type_to_event_def.values()),
                guard_defs=collected.guard_defs,
                middleware_defs=middleware_defs(middlewares),
            ),
            effect_defs=collected.effect_defs,
            dependency_defs=collected.dependency_defs,
            effect_middleware_defs=middleware_defs(effect_middlewares),
        )

    @property
    def model(self) -> ApplicationModel:
        """The resolved links of the definitions: what the application consists of."""
        return self._environment.model

    async def __aenter__(self) -> Self:
        await self._environment.__aenter__()
        _logger.info(
            "fidem started: %s %s %s, %s",
            self._info.name,
            self._info.version,
            self._info.role,
            _summary(self.model),
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._environment.__aexit__(exc_type, exc, traceback)
        _logger.info("fidem stopped")

    async def serve(self) -> None:
        """Runs `fidem` until SIGINT or SIGTERM, then stops it and returns, a second signal cancels the stop.

        It enters `fidem` itself and sets the handlers of the signals, so it runs in the main thread. The previous
        handlers come back on exit. A cancellation from outside is raised as usual.
        """
        task = current_task()
        if task is None:
            raise RuntimeError("serve() runs in an asyncio task")
        with StopSignals(task) as signals:
            try:
                async with self:
                    _logger.info("Waiting for SIGINT or SIGTERM")
                    await get_running_loop().create_future()
            except CancelledError:
                for _ in range(signals.received):
                    task.uncancel()
                if task.cancelling():
                    raise

    async def handle[ResultT](
        self,
        message: Command[ResultT] | Query[ResultT],
        *inputs: object,
        message_id: str | None = None,
    ) -> ResultT:
        """Runs the operation of the command or the query and returns its result, the guards get the inputs.

        `message_id` is a client key, the seed of the message id of the operation: the same key gives the same
        operation. Without it the operation gets a random message id, an empty one is a `ValueError`.
        """
        return await self._environment.handle(message, *inputs, message_id=message_id)


def _summary(model: ApplicationModel) -> str:
    messages = model.operation_engine.messages
    commands = sum(not isinstance(message.definition, QueryDef) for message in messages)
    event_handlers = sum(len(event.handlers) for event in model.operation_engine.events)
    return (
        f"{commands} commands, {len(messages) - commands} queries, "
        f"{event_handlers} event handlers, {len(model.services)} services"
    )


def _unique(definitions: Iterable[object]) -> Sequence[object]:
    return tuple({id(definition): definition for definition in definitions}.values())


@dataclass(slots=True)
class _Definitions:
    """Definitions of the core sorted by kind, the definitions of one event are merged."""

    command_defs: MutableSequence[CommandDef[Any]] = field(default_factory=list)
    query_defs: MutableSequence[QueryDef[Any]] = field(default_factory=list)
    type_to_event_def: MutableMapping[type[Any], EventDef[Any]] = field(default_factory=dict)
    guard_defs: MutableSequence[GuardDef[Any] | GuardInputDef[Any]] = field(default_factory=list)
    effect_defs: MutableSequence[EffectDef[Any]] = field(default_factory=list)
    dependency_defs: MutableSequence[EffectDependencyDef[Any]] = field(default_factory=list)

    def add_all(self, definitions: Iterable[object]) -> None:
        for definition in definitions:
            self._add(definition)

    def _add(self, definition: object) -> None:
        match definition:
            case StagedCommandDef() | AtomicCommandDef():
                self.command_defs.append(definition)
            case QueryDef():
                self.query_defs.append(definition)
            case EventDef():
                self._add_event_def(definition)
            case GuardDef() | GuardInputDef():
                self.guard_defs.append(definition)
            case EffectDef():
                self.effect_defs.append(definition)
            case EffectDependencyDef():
                self.dependency_defs.append(definition)
            case _:
                declared = declared_definition(definition)
                if declared is None:
                    raise UnsupportedDefinitionError(definition)
                self._add(declared)

    def _add_event_def(self, event_def: EventDef[Any]) -> None:
        """Each handler declares the event anew, so the definitions of one event merge their handlers."""
        known_def = self.type_to_event_def.get(event_def.event_type)
        if known_def is None:
            self.type_to_event_def[event_def.event_type] = event_def
            return
        if (known_def.name, known_def.version) != (event_def.name, event_def.version):
            raise DuplicateEventDefError([known_def, event_def])
        self.type_to_event_def[event_def.event_type] = replace(
            known_def,
            handler_defs=(*known_def.handler_defs, *event_def.handler_defs),
        )
