__all__ = [
    "DefinitionError",
    "Error",
]


class Error(Exception):
    """The base of the errors that fidem raises, except `ValueError` and `TypeError` from its own bugs."""


class DefinitionError(Error):
    """An operation does what its definitions do not allow, a bug of the definitions or of the code.

    The handlers and the middlewares of the operation do not get the error, so no `except` turns it into a result.
    """
