from ast import Import, ImportFrom, parse, walk
from collections.abc import Iterable, Iterator
from pathlib import Path

import fidem

FIDEM_DIR = Path(fidem.__file__).parent
CORE_DIR = FIDEM_DIR / "core"
EXT_DIR = FIDEM_DIR / "ext"


def imported_modules(path: Path) -> Iterator[str]:
    for node in walk(parse(path.read_text(encoding="utf-8"))):
        match node:
            case Import(names=names):
                yield from (alias.name for alias in names)
            case ImportFrom(module=str(module), level=0):
                yield module
            case _:
                pass


def is_inside(module: str, package: str) -> bool:
    return module == package or module.startswith(f"{package}.")


def application_api_paths() -> Iterable[Path]:
    return (
        path
        for path in FIDEM_DIR.rglob("*.py")
        if not path.is_relative_to(CORE_DIR) and not path.is_relative_to(EXT_DIR)
    )


class TestCore:
    def test_imports_nothing_from_fidem_outside_core(self) -> None:
        violations = [
            f"{path.relative_to(CORE_DIR)}: {module}"
            for path in sorted(CORE_DIR.rglob("*.py"))
            for module in imported_modules(path)
            if is_inside(module, "fidem") and not is_inside(module, "fidem.core")
        ]

        assert violations == []


class TestApplicationApi:
    def test_imports_nothing_from_ext(self) -> None:
        violations = [
            f"{path.relative_to(FIDEM_DIR)}: {module}"
            for path in sorted(application_api_paths())
            for module in imported_modules(path)
            if is_inside(module, "fidem.ext")
        ]

        assert violations == []
