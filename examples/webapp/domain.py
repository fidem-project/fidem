"""Domain types and errors of the wallets: users, sessions, transfers and the activity feed."""

from dataclasses import field
from datetime import datetime
from decimal import Decimal
from hashlib import scrypt, sha256
from hmac import compare_digest
from typing import Annotated, Self
from uuid import UUID

from pydantic import Field, StringConstraints
from pydantic.dataclasses import dataclass

__all__ = [
    "Activity",
    "Amount",
    "AuthenticationError",
    "ConflictError",
    "Credentials",
    "Email",
    "EmailTakenError",
    "InsufficientFundsError",
    "InvalidCredentialsError",
    "NotFoundError",
    "Participant",
    "PasswordHash",
    "RecipientNotFoundError",
    "SelfTransferError",
    "Session",
    "Transfer",
    "User",
    "UserId",
    "hash_token",
]

type UserId = UUID
# Emails are compared in lower case, so one address cannot register twice in different cases.
type Email = Annotated[str, StringConstraints(strip_whitespace=True, to_lower=True, pattern=r"^[^@\s]+@[^@\s]+$")]
type Amount = Annotated[Decimal, Field(gt=0, decimal_places=2)]


# ── Errors ────────────────────────────────────────────────
# The web layer maps each kind of error to its HTTP status.
class AuthenticationError(Exception):
    pass


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


class InvalidCredentialsError(AuthenticationError):
    def __init__(self) -> None:
        super().__init__("Invalid email or password")


class EmailTakenError(ConflictError):
    def __init__(self, email: Email) -> None:
        super().__init__(f"Email {email} is taken")


class RecipientNotFoundError(NotFoundError):
    def __init__(self, email: Email) -> None:
        super().__init__(f"Recipient {email} not found")


class SelfTransferError(ConflictError):
    def __init__(self) -> None:
        super().__init__("Cannot transfer to yourself")


class InsufficientFundsError(ConflictError):
    def __init__(self) -> None:
        super().__init__("Insufficient funds")


# ── Users ─────────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class User:
    id: UserId
    email: Email
    balance: Decimal


@dataclass(frozen=True, slots=True)
class PasswordHash:
    """A password hashed with scrypt.

    Hashing is a pure function of the password and the salt, so effectful code calls it directly,
    and only the salt comes from an effect.
    """

    digest: bytes = field(repr=False)
    salt: bytes = field(repr=False)

    @classmethod
    def create(cls, password: str, salt: bytes) -> Self:
        return cls(digest=_scrypt(password, salt), salt=salt)

    def matches(self, password: str) -> bool:
        return compare_digest(self.digest, _scrypt(password, self.salt))


def _scrypt(password: str, salt: bytes) -> bytes:
    # The cost recommended for interactive logins.
    return scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1)


@dataclass(frozen=True, slots=True)
class Credentials:
    user_id: UserId
    password: PasswordHash


# ── Sessions ──────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class Session:
    """A session stores the hash of its token, so a leaked table does not let anyone log in."""

    token_hash: str = field(repr=False)
    user_id: UserId
    expires_at: datetime


def hash_token(token: str) -> str:
    return sha256(token.encode()).hexdigest()


# ── Transfers ─────────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class Participant:
    id: UserId
    email: Email


@dataclass(frozen=True, slots=True)
class Transfer:
    id: str
    """The id of the effect that recorded the transfer, so a retried command finds the transfer it made."""
    sender: Participant
    recipient: Participant
    amount: Amount
    created_at: datetime


@dataclass(frozen=True, slots=True)
class Activity:
    text: str
    created_at: datetime
