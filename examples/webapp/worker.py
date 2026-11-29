"""The worker of the wallets: it dispatches the events of the outbox to their handlers until it gets SIGINT or SIGTERM."""

from asyncio import Event, get_running_loop, run
from logging import INFO, basicConfig
from signal import SIGINT, SIGTERM

from examples.webapp.application import create_fidem
from examples.webapp.settings import Settings
from fidem.ext.asyncpg import AsyncpgOutbox


async def main() -> None:
    # `docker stop` and systemd send SIGTERM, so the worker waits for it as well as for Ctrl+C,
    # and the dispatcher finishes the current deliveries on stop.
    stopped = Event()
    for signal in (SIGINT, SIGTERM):
        get_running_loop().add_signal_handler(signal, stopped.set)
    # The dispatcher is a service of the outbox, so it runs while fidem runs.
    async with create_fidem(Settings.from_environ(), AsyncpgOutbox()):
        await stopped.wait()


if __name__ == "__main__":
    basicConfig(level=INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run(main())
