from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from fidem.ext.dashboard import agent
from tests.unit.dashboard.server import METRICS_PERIOD, FakeDashboard


@pytest.fixture(autouse=True)
def short_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reconnections and metrics in milliseconds instead of seconds, the doubling and the jitter stay."""
    monkeypatch.setattr(agent, "_MIN_DELAY", 0.01)
    monkeypatch.setattr(agent, "_METRICS_PERIOD", METRICS_PERIOD)


@pytest_asyncio.fixture
async def dashboard() -> AsyncIterator[FakeDashboard]:
    async with FakeDashboard() as dashboard:
        yield dashboard
