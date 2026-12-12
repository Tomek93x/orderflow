"""A service imports only contracts, shared and itself: never another service or the web."""

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src" / "orderflow"
SERVICES = sorted(p.name for p in (SRC / "services").iterdir() if (p / "__init__.py").exists())


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


@pytest.mark.parametrize("service", SERVICES)
def test_service_imports_stay_inside_its_boundary(service: str) -> None:
    allowed = ("orderflow.contracts", "orderflow.shared", f"orderflow.services.{service}")
    for path in (SRC / "services" / service).rglob("*.py"):
        for module in imported_modules(path):
            if module.startswith("orderflow"):
                assert module.startswith(allowed), f"{path.relative_to(SRC)} imports {module}"


def test_contracts_and_shared_do_not_import_services_or_web() -> None:
    for package in ("contracts", "shared"):
        for path in (SRC / package).rglob("*.py"):
            for module in imported_modules(path):
                assert not module.startswith(("orderflow.services", "orderflow.web")), (
                    f"{path.relative_to(SRC)} imports {module}"
                )


def test_web_does_not_import_services() -> None:
    for path in (SRC / "web").rglob("*.py"):
        for module in imported_modules(path):
            assert not module.startswith("orderflow.services"), f"{path} imports {module}"


def test_four_services() -> None:
    assert SERVICES == ["inventory", "notifications", "orders", "payments"]
