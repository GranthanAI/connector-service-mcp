"""Adding an app must not need a Python change, so no app is named in the code (docs/ARCHITECTURE.md).

src/ may mention an app in comments and docstrings, never in code (identifiers, strings, names). One exception, by
the owner's spec: the revoke kind `github_grant` is the NAME of a strategy (a way of revoking), not an app branch.
"""

import ast
import re
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src" / "connector"
APP_NAMES = re.compile(r"github|notion", re.IGNORECASE)
ALLOWED_STRINGS = {"github_grant"}


def _docstring_nodes(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            first = node.body[0] if node.body else None
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                ids.add(id(first.value))
    return ids


def test_src_names_no_app_outside_comments_and_docstrings() -> None:
    offenders: list[str] = []
    for path in sorted(SRC.rglob("*.py")):
        if "gen" in path.relative_to(SRC).parts[:1]:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        docstrings = _docstring_nodes(tree)
        for node in ast.walk(tree):
            text = None
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                if id(node) in docstrings or node.value in ALLOWED_STRINGS:
                    continue
                text = node.value
            elif isinstance(node, ast.Name):
                text = node.id
            elif isinstance(node, ast.Attribute):
                text = node.attr
            elif isinstance(node, ast.arg):
                text = node.arg
            elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                text = node.name
            if text and APP_NAMES.search(text):
                offenders.append(
                    f"{path.relative_to(SRC.parent.parent)}:{node.lineno}: {text[:60]!r}"
                )
    assert not offenders, "an app is named in code:\n" + "\n".join(offenders)
