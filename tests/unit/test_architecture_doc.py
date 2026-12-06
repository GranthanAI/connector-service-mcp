"""docs/ARCHITECTURE.md only cites paths that exist."""

import re

from tests.support.containers import ROOT

CITED = re.compile(r"`((?:src|connectors|docs|tests|scripts|contracts)/[A-Za-z0-9_./<>{}-]*)`")


def test_every_path_cited_in_architecture_exists() -> None:
    text = (ROOT / "docs" / "ARCHITECTURE.md").read_text(encoding="utf-8")
    missing = []
    for cited in CITED.findall(text):
        if any(ch in cited for ch in "<>{}"):
            continue  # a placeholder such as connectors/<id>/
        if not (ROOT / cited.rstrip("/")).exists():
            missing.append(cited)
    assert not missing, missing
