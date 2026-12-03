"""The worker of the wallets: it dispatches the events of the outbox to their handlers until it gets SIGINT or SIGTERM."""

from asyncio import run
from logging import INFO, basicConfig

from examples.webapp.application import create_fidem
from examples.webapp.settings import Settings
from fidem.ext.asyncpg import AsyncpgOutbox

if __name__ == "__main__":
    # fidem only writes to its loggers, the application sets their format and level.
    basicConfig(level=INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # The dispatcher is a service of the outbox, so it runs while fidem runs, and the stop finishes the current deliveries.
    run(create_fidem(Settings.from_environ(), AsyncpgOutbox(), role="worker").serve())
