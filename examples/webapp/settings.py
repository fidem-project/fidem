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

    @classmethod
    def from_environ(cls) -> Self:
        return cls(database_url=environ.get("DATABASE_URL", _DEFAULT_DATABASE_URL))
