"""Check that harvester classes define only the methods in BaseHarvester (see AGENTS.md)."""

import ast
from pathlib import Path

HARVESTERS = Path(__file__).resolve().parents[1] / "harvesters"

# Remove a harvester from this list once its extra methods are moved.
NOT_YET_ALIGNED = {"oai_qdc"}


def class_methods(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        item.name
        for node in tree.body
        if isinstance(node, ast.ClassDef)
        for item in node.body
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))
    }


def test_harvester_classes_have_only_template_methods() -> None:
    template = class_methods(HARVESTERS / "base.py")
    extra = {
        path.stem: sorted(class_methods(path) - template) for path in HARVESTERS.glob("*.py")
    }
    # An aligned harvester left in the list also fails, so the list stays accurate.
    assert {name for name, methods in extra.items() if methods} == NOT_YET_ALIGNED
