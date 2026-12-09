import sys
from json import dumps
from subprocess import run
from textwrap import dedent

import msgspec
import pytest

from fidem.core import Operation, OperationKind
from fidem.ext.dashboard.metrics import MetricsCollector
from fidem.ext.dashboard.protocol import (
    METRICS,
    ErrorResponse,
    HelloParams,
    Manifest,
    Metrics,
    Notification,
    Request,
    Response,
)
from tests.unit.operation_engine.helpers import MESSAGE_ID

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
    [Request[HelloParams], Response[Manifest], Notification[Metrics], ErrorResponse],
    ids=["hello", "manifest", "metrics", "error"],
)
def test_server_builds_json_schema_of_protocol(model: object) -> None:
    """The server generates the TypeScript types of the front from these schemas."""
    assert "$defs" in msgspec.json.schema(model)


def test_server_decodes_snapshot_of_agent() -> None:
    collector = MetricsCollector()
    operation = Operation(kind=OperationKind.QUERY_HANDLER, name="ping", message_id=MESSAGE_ID)
    collector.operation_started(operation)
    collector.operation_finished(operation, None)
    notification = Notification(jsonrpc="2.0", method=METRICS, params=next(collector.snapshots()))

    decoded = msgspec.json.decode(dumps(notification), type=Notification[Metrics])

    assert decoded["params"]["operations"][0]["durations"] == list(notification["params"]["operations"][0]["durations"])
