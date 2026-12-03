from asyncio import CancelledError, Event as AsyncioEvent, Task, create_task, get_running_loop, sleep
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass, field
from datetime import timedelta
from logging import DEBUG, INFO, WARNING
from signal import SIGINT, SIGTERM, Signals, getsignal, raise_signal
from typing import Final

import pytest

from fidem import (
    Command,
    EffectDependencyLifetime,
    Event,
    Fidem,
    InternalEffect,
    StagedEffectful,
    command,
    command_handler,
    dependency,
    effect,
    effect_handler,
    event,
    event_handler,
    instance,
)
from fidem.core import OutboxDispatcherOptions
from fidem.ext.memory import MemoryOutbox, OutboxStatus
from tests.applications import make_fidem


@command("publish")
@dataclass(frozen=True, slots=True)
class PublishCommand(Command[None]):
    pass


@event("published")
@dataclass(frozen=True, slots=True)
class PublishedEvent(Event):
    pass


@effect("work")
@dataclass(frozen=True, slots=True)
class WorkEffect(InternalEffect[None]):
    pass


@dataclass(frozen=True, slots=True)
class Work:
    """The handler of the event works until the test lets it finish."""

    started: AsyncioEvent = field(default_factory=AsyncioEvent)
    finish: AsyncioEvent = field(default_factory=AsyncioEvent)


@command_handler
def publish(command: PublishCommand) -> StagedEffectful[None, PublishedEvent]:
    yield from PublishedEvent()


@event_handler
def handle_published(event: PublishedEvent) -> StagedEffectful[None]:
    yield from WorkEffect()


@effect_handler
async def handle_work(effect: WorkEffect, work: Work) -> None:
    work.started.set()
    await work.finish.wait()


class Started:
    pass


class App:
    """`fidem` with the outbox in memory, `started` is set once its services have started."""

    def __init__(self, *, stop_timeout: timedelta = timedelta(minutes=1)) -> None:
        self.started: Final = AsyncioEvent()
        self.work: Final = Work()
        self.outbox: Final = MemoryOutbox(OutboxDispatcherOptions(stop_timeout=stop_timeout))

        @dependency(lifetime=EffectDependencyLifetime.SERVICE)
        async def signal_start() -> AsyncGenerator[Started]:
            self.started.set()
            yield Started()

        self.fidem: Final = Fidem(
            name="serve",
            version="2.0",
            role="worker",
            definitions=[publish, handle_published, handle_work, instance(self.work), self.outbox, signal_start],
        )

    async def serve(self) -> Task[None]:
        serving = create_task(self.fidem.serve())
        await self.started.wait()
        return serving

    async def serve_with_running_delivery(self) -> Task[None]:
        serving = await self.serve()
        await self.fidem.handle(PublishCommand())
        await self.work.started.wait()
        return serving


def stop_handlers() -> Sequence[object]:
    return [getsignal(SIGINT), getsignal(SIGTERM)]


def messages(caplog: pytest.LogCaptureFixture) -> Sequence[tuple[str, str]]:
    return [(record.levelname, record.getMessage()) for record in caplog.records]


@pytest.mark.timeout(5)
class TestServe:
    @pytest.mark.parametrize("stop_signal", [SIGINT, SIGTERM])
    async def test_stops_and_returns_on_signal(self, stop_signal: Signals, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(INFO, logger="fidem")
        serving = await App().serve()

        raise_signal(stop_signal)
        await serving

        assert messages(caplog) == [
            ("INFO", "Outbox dispatcher started, up to 10 deliveries at once, polling every 0:00:05"),
            ("INFO", "fidem started: serve 2.0 worker, 1 commands, 0 queries, 1 event handlers, 2 services"),
            ("INFO", "Waiting for SIGINT or SIGTERM"),
            ("INFO", f"Received {stop_signal.name}, stopping"),
            ("INFO", "fidem stopped"),
        ]

    async def test_lets_running_delivery_finish_on_first_signal(self, caplog: pytest.LogCaptureFixture) -> None:
        caplog.set_level(DEBUG, logger="fidem.core.outbox")
        app = App()
        serving = await app.serve_with_running_delivery()

        raise_signal(SIGTERM)
        get_running_loop().call_later(0.05, app.work.finish.set)
        await serving

        [row] = app.outbox.rows
        assert (row.status, row.attempts) == (OutboxStatus.DONE, 1)
        [stopping, delivered] = messages(caplog)[1:]
        assert stopping == ("INFO", "Outbox dispatcher stopping, waiting up to 0:01:00 for 1 deliveries")
        assert delivered[0] == "DEBUG"
        assert delivered[1].startswith(f"Delivered {row.message_id} of event published to handler handle_published in")

    async def test_cancels_running_delivery_on_second_signal(self, caplog: pytest.LogCaptureFixture) -> None:
        app = App()
        serving = await app.serve_with_running_delivery()

        raise_signal(SIGTERM)
        await sleep(0.05)
        raise_signal(SIGINT)
        await serving

        [row] = app.outbox.rows
        # A cancelled delivery is available again and its attempt does not count.
        assert (row.status, row.attempts) == (OutboxStatus.PENDING, 0)
        assert messages(caplog) == [
            ("WARNING", "Received SIGINT during the stop, cancelling running operations"),
            ("WARNING", "Outbox dispatcher cancelled 1 running deliveries"),
        ]

    async def test_cancels_delivery_that_does_not_finish_in_stop_timeout(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(WARNING, logger="fidem")
        app = App(stop_timeout=timedelta(seconds=0.05))
        serving = await app.serve_with_running_delivery()

        raise_signal(SIGTERM)
        await serving

        assert app.work.finish.is_set() is False
        assert messages(caplog) == [("WARNING", "Outbox dispatcher cancelled 1 running deliveries")]

    async def test_restores_previous_signal_handlers(self) -> None:
        previous = stop_handlers()
        serving = await App().serve()

        assert stop_handlers() != previous
        raise_signal(SIGTERM)
        await serving
        assert stop_handlers() == previous

    async def test_restores_previous_signal_handlers_when_start_fails(self) -> None:
        @dependency(lifetime=EffectDependencyLifetime.SERVICE)
        async def broken() -> AsyncGenerator[Started]:
            raise ValueError("broken")
            yield Started()  # pyright: ignore[reportUnreachable] - makes the factory an async generator

        previous = stop_handlers()

        with pytest.raises(ValueError, match="broken"):
            await make_fidem(definitions=[broken]).serve()

        assert stop_handlers() == previous

    async def test_raises_cancellation_from_outside(self) -> None:
        serving = await App().serve()

        serving.cancel()

        with pytest.raises(CancelledError):
            await serving
