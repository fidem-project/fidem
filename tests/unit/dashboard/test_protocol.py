import sys
from json import dumps
from subprocess import run
from textwrap import dedent

import msgspec
import pytest

from fidem.ext.dashboard.metrics import MetricsCollector
from fidem.ext.dashboard.operations import OperationFeed
from fidem.ext.dashboard.protocol import (
    METRICS,
    OPERATION,
    OPERATIONS,
    ErrorResponse,
    HelloParams,
    Manifest,
    Metrics,
    Notification,
    Operation,
    Operations,
    Request,
    Response,
)
from tests.unit.dashboard.steps import run as run_operation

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
    [
        Request[HelloParams],
        Response[Manifest],
        Notification[Metrics],
        Notification[Operations],
        Notification[Operation],
        ErrorResponse,
    ],
    ids=["hello", "manifest", "metrics", "operations", "operation", "error"],
)
def test_server_builds_json_schema_of_protocol(model: object) -> None:
    """The server generates the TypeScript types of the front from these schemas."""
    assert "$defs" in msgspec.json.schema(model)


def test_server_decodes_snapshot_of_agent() -> None:
    collector = MetricsCollector()
    run_operation(collector)
    notification = Notification(jsonrpc="2.0", method=METRICS, params=next(collector.snapshots()))

    decoded = msgspec.json.decode(dumps(notification), type=Notification[Metrics])

    assert decoded["params"]["operations"][0]["durations"] == list(notification["params"]["operations"][0]["durations"])


def test_server_decodes_feed_of_agent() -> None:
    feed = OperationFeed()
    run_operation(feed, error=ValueError("no"))
    operations = Notification(jsonrpc="2.0", method=OPERATIONS, params=next(feed.operations()))
    steps = feed.operation(1)
    assert steps is not None
    feed_operation = Notification(jsonrpc="2.0", method=OPERATION, params=next(steps))

    decoded_operations = msgspec.json.decode(dumps(operations), type=Notification[Operations])
    decoded_operation = msgspec.json.decode(dumps(feed_operation), type=Notification[Operation])

    assert decoded_operations["params"]["operations"][0]["error_type"] == "ValueError"
    assert decoded_operation["params"]["steps"][0]["error"] == {"type": "ValueError", "message": "no"}
