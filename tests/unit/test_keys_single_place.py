"""Every Valkey key is built in platform/valkey/keys.py; a grep finds the namespace string nowhere else."""

import re
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
KEYS = SRC / "connector" / "platform" / "valkey" / "keys.py"


def test_the_key_namespace_appears_only_in_keys_py() -> None:
    pattern = re.compile(r"""["']conn:""")
    offenders = [
        str(p.relative_to(SRC))
        for p in SRC.rglob("*.py")
        if p != KEYS and pattern.search(p.read_text(encoding="utf-8"))
    ]
    assert offenders == []
    assert 'DEFAULT_NAMESPACE = "conn:"' in KEYS.read_text(encoding="utf-8")
