import sys
from subprocess import run
from textwrap import dedent

import msgspec
import pytest

from fidem.ext.dashboard.protocol import ErrorResponse, HelloParams, Manifest, Request, Response

IMPORT_WITHOUT_WEBSOCKETS = dedent(
    """
    import sys
    from importlib.abc import MetaPathFinder

    class BlockWebsockets(MetaPathFinder):
        def find_spec(self, name, path, target=None):
            if name.partition(".")[0] == "websockets":
                raise ModuleNotFoundError(name)

    sys.meta_path.insert(0, BlockWebsockets())
    import fidem.ext.dashboard.manifest
    import fidem.ext.dashboard.protocol
    """
)


def test_imports_protocol_and_manifest_without_websockets() -> None:
    result = run(  # noqa: S603 - runs this interpreter with a fixed script
        [sys.executable, "-c", IMPORT_WITHOUT_WEBSOCKETS],
        capture_output=True,
        text=True,
        check=False,
    )

    assert (result.returncode, result.stderr) == (0, "")


@pytest.mark.parametrize(
    "model",
    [Request[HelloParams], Response[Manifest], ErrorResponse],
    ids=["hello", "manifest", "error"],
)
def test_server_builds_json_schema_of_protocol(model: object) -> None:
    """The server generates the TypeScript types of the front from these schemas."""
    assert "$defs" in msgspec.json.schema(model)
