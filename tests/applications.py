from functools import partial
from typing import Final

from fidem import Fidem

TEST_NAME: Final = "test"
TEST_VERSION: Final = "1"
TEST_ROLE: Final = "test"

make_fidem: Final = partial(Fidem, name=TEST_NAME, version=TEST_VERSION, role=TEST_ROLE)
"""Makes `Fidem` of a test application, the tests that do not check the name, the version or the role use it."""
