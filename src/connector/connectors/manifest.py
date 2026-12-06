"""Reads connectors/<id>/ folders: connector.yaml, tools.md, and the catalogue version (a hash of the folders).

No schema and no adapters here, so platform/settings.py can use it for the production guard without importing the world.

tools.md format (one section per tool; text for the model and the UI lives here, not in connector.yaml):

    ## search_repositories
    description: What the tool does, as the model should read it.
    when_to_use: When the model should pick it.
    when_not_to_use: When it should not.
    user_description: Short text for the Settings page.

A line that does not start with one of the four labels continues the field above it. Lines before the first
`## ` heading are free text. The tool name must be a key of `tools:` in connector.yaml.
"""

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

YAML_NAME = "connector.yaml"
TOOLS_NAME = "tools.md"
TEXT_FIELDS = ("description", "when_to_use", "when_not_to_use", "user_description")
_HEADING = re.compile(r"^##\s+(\S+)\s*$")
_LABEL = re.compile(r"^([a-z_]+):(?:\s+(.*))?$")


@dataclass(frozen=True)
class RawConnector:
    folder: Path
    label: str  # "connectors/github/connector.yaml": what error messages call the file
    doc: Any  # the parsed YAML (not yet validated)
    tools_text: dict[str, dict[str, str]]
    tools_label: str


def is_connector_folder(path: Path) -> bool:
    return path.is_dir() and not path.name.startswith(("_", "."))


def folders(root: Path) -> list[Path]:
    return sorted(p for p in root.iterdir() if is_connector_folder(p))


def parse_tools_md(text: str, label: str) -> tuple[dict[str, dict[str, str]], list[str]]:
    sections: dict[str, dict[str, str]] = {}
    problems: list[str] = []
    current: dict[str, str] | None = None
    field: str | None = None
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        heading = _HEADING.match(stripped)
        if heading:
            name = heading.group(1)
            if name in sections:
                problems.append(f"{label}:{number}: tool {name!r} has two sections")
            current = sections.setdefault(name, {})
            field = None
            continue
        if current is None or not stripped:
            continue
        label_match = _LABEL.match(stripped)
        if label_match and label_match.group(1) in TEXT_FIELDS:
            field = label_match.group(1)
            if field in current:
                problems.append(f"{label}:{number}: {field} appears twice in one section")
            current[field] = (label_match.group(2) or "").strip()
        elif label_match and label_match.group(2):
            problems.append(
                f"{label}:{number}: unknown field {label_match.group(1)!r} (use {', '.join(TEXT_FIELDS)})"
            )
        elif field is None:
            problems.append(f"{label}:{number}: text before the first field of the section")
        else:
            current[field] = f"{current[field]} {stripped}".strip()
    return sections, problems


def read_connectors(root: Path) -> tuple[list[RawConnector], list[str]]:
    """Every connectors/<id>/ folder (folders starting with `_` or `.` are skipped, e.g. `_template`)."""
    problems: list[str] = []
    found: list[RawConnector] = []
    try:
        entries = folders(root)
    except OSError as exc:
        return [], [f"{root.name}: cannot read the connectors folder ({type(exc).__name__})"]
    for folder in entries:
        label = f"{root.name}/{folder.name}/{YAML_NAME}"
        tools_label = f"{root.name}/{folder.name}/{TOOLS_NAME}"
        try:
            doc = yaml.safe_load((folder / YAML_NAME).read_text(encoding="utf-8"))
        except OSError:
            problems.append(f"{label}: file is missing or unreadable")
            continue
        except yaml.YAMLError as exc:
            where = getattr(exc, "problem_mark", None)
            line = f" (line {where.line + 1})" if where is not None else ""
            problems.append(f"{label}: not valid YAML{line}")
            continue
        tools_text: dict[str, dict[str, str]] = {}
        tools_file = folder / TOOLS_NAME
        if tools_file.is_file():
            try:
                tools_text, md_problems = parse_tools_md(
                    tools_file.read_text(encoding="utf-8"), tools_label
                )
                problems.extend(md_problems)
            except OSError:
                problems.append(f"{tools_label}: file is unreadable")
        found.append(RawConnector(folder, label, doc, tools_text, tools_label))
    if not entries:
        problems.append(f"{root.name}: no connector folders found")
    return found, problems


def catalog_hash(root: Path) -> str:
    """A stable version of what is on disk: sha256 over every loaded folder's connector.yaml and tools.md, with
    line endings normalised so a Windows and a Linux checkout agree. Changing any word changes it."""
    digest = hashlib.sha256()
    for folder in folders(root):
        for name in (YAML_NAME, TOOLS_NAME):
            path = folder / name
            if not path.is_file():
                continue
            body = path.read_bytes().replace(b"\r\n", b"\n")
            digest.update(f"{folder.name}/{name}\0".encode())
            digest.update(body)
            digest.update(b"\0")
    return digest.hexdigest()[:16]


@dataclass(frozen=True)
class ConnectorStub:
    """What the production guard needs, without validating or importing adapters."""

    app_id: str
    enabled: bool
    auth_kind: str
    client_id_env: str
    client_secret_env: str


def default_env_names(app_id: str) -> tuple[str, str]:
    prefix = f"CONNECTOR_{app_id.upper()}_CLIENT"
    return f"{prefix}_ID", f"{prefix}_SECRET"


def scan(root: Path) -> list[ConnectorStub]:
    stubs: list[ConnectorStub] = []
    for raw in read_connectors(root)[0]:
        doc = raw.doc if isinstance(raw.doc, dict) else {}
        auth: dict[str, Any] = doc["auth"] if isinstance(doc.get("auth"), dict) else {}
        id_env, secret_env = default_env_names(raw.folder.name)
        stubs.append(
            ConnectorStub(
                app_id=raw.folder.name,
                enabled=bool(doc.get("enabled", True)),
                auth_kind=str(auth.get("kind", "")),
                client_id_env=str(auth.get("client_id_env") or id_env),
                client_secret_env=str(auth.get("client_secret_env") or secret_env),
            )
        )
    return stubs
