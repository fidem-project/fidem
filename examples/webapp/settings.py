from dataclasses import field
from os import environ
from typing import Final, Self

from pydantic.dataclasses import dataclass

__all__ = [
    "Settings",
]

_DEFAULT_DATABASE_URL: Final = "postgresql://postgres@localhost:5432/postgres"


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str
    dashboard_url: str | None = None
    """The processes connect to the dashboard only when it is set."""
    dashboard_token: str = field(default="", repr=False)

    @classmethod
    def from_environ(cls) -> Self:
        return cls(
            database_url=environ.get("DATABASE_URL", _DEFAULT_DATABASE_URL),
            dashboard_url=environ.get("DASHBOARD_URL"),
            dashboard_token=environ.get("DASHBOARD_TOKEN", ""),
        )
