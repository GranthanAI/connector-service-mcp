"""Walk the production guard (`Settings.validate_production`) over an env file and print every problem, never a value.

    uv run python -m scripts.prod_check deploy/connector.env.example     # the production-shaped placeholders: expect no problems
    uv run python -m scripts.prod_check .env.example                      # development values: expect a long list
    uv run python -m scripts.prod_check /path/to/connector.env            # your real file, before deploying

Only setting NAMES and the rule text are printed. Exit code 1 when the service would refuse to start with ENV=prod.
"""

import sys
from pathlib import Path

from connector.platform.settings import Settings


def read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def check(values: dict[str, str]) -> list[str]:
    # build as "dev" so the validator does not raise, then ask the guard what is wrong for production
    return Settings(_env_file=None, **{**values, "ENV": "dev"}).validate_production()  # type: ignore[arg-type]


def main(argv: list[str]) -> int:
    if len(argv) != 1:
        print(__doc__)
        return 2
    path = Path(argv[0])
    if not path.is_file():
        print(f"error: {path} not found", file=sys.stderr)
        return 2
    problems = check(read_env(path))
    if not problems:
        print(f"{path}: production guard passes (the service would start with ENV=prod)")
        return 0
    print(f"{path}: the service would REFUSE to start with ENV=prod ({len(problems)} problems):")
    for problem in problems:
        print(f"  - {problem}")
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
