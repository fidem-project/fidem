from fidem.core.effects import (
    ControlEffect,
    DatabaseEffect,
    DatabaseReadEffect,
    DatabaseWriteEffect,
    ExternalReadEffect,
    ExternalWriteEffect,
    InternalEffect,
)


class TestInternalEffect(InternalEffect[str]):
    pass


class TestExternalReadEffect(ExternalReadEffect[str]):
    pass


class TestExternalWriteEffect(ExternalWriteEffect[str]):
    pass


class TestDatabaseReadEffect(DatabaseReadEffect[str]):
    pass


class TestDatabaseWriteEffect(DatabaseWriteEffect[str]):
    pass


class TestDatabaseEffect(DatabaseEffect[str]):
    """A database effect that is neither a read nor a write."""


class TestControlEffect(ControlEffect[str]):
    pass
