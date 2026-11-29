"""Creates and updates the tables of the wallets and of fidem, a separate step of the deploy."""

from asyncio import run

from asyncpg import create_pool

from examples.webapp.postgres import WEBAPP_SECTION
from examples.webapp.settings import Settings
from fidem.ext.asyncpg import OUTBOX_SECTION, migrate


async def main() -> None:
    async with create_pool(Settings.from_environ().database_url) as pool:
        await migrate(pool, [OUTBOX_SECTION, WEBAPP_SECTION])


if __name__ == "__main__":
    run(main())
