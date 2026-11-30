"""Tool results (LLD 4.5): flatten MCP content parts to text and cut to a limit."""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum


class PartKind(StrEnum):
    TEXT = "text"
    RESOURCE_LINK = "resource_link"
    IMAGE = "image"
    OTHER = "other"  # audio, binary, embedded resources: dropped in v1


@dataclass(frozen=True)
class ContentPart:
    kind: PartKind
    text: str = ""
    uri: str = ""
    title: str = ""


def flatten_content(parts: Sequence[ContentPart]) -> str:
    """Text parts joined with blank lines; resource links as `[link] title — uri`; images as `[image omitted]`;
    anything else as `[content omitted]`."""
    lines: list[str] = []
    for part in parts:
        if part.kind is PartKind.TEXT:
            lines.append(part.text)
        elif part.kind is PartKind.RESOURCE_LINK:
            label = part.title or part.uri
            lines.append(f"[link] {label} — {part.uri}" if part.title else f"[link] {part.uri}")
        elif part.kind is PartKind.IMAGE:
            lines.append("[image omitted]")
        else:
            lines.append("[content omitted]")
    return "\n\n".join(lines)


def _is_high(ch: str) -> bool:
    return "\ud800" <= ch <= "\udbff"


def _is_low(ch: str) -> bool:
    return "\udc00" <= ch <= "\udfff"


def truncate_text(text: str, limit: int) -> tuple[str, bool, int]:
    """(text, truncated, total_chars). The result is never longer than `limit`, never ends inside a surrogate
    pair, and is cut at the last newline when one falls in the last 20% of the window."""
    total = len(text)
    if total <= limit:
        return text, False, total
    if limit <= 0:
        return "", True, total
    cut = limit
    if _is_high(text[cut - 1]) and _is_low(text[cut]):
        cut -= 1  # do not split a surrogate pair
    window = text[:cut]
    newline = window.rfind("\n")
    if newline != -1 and newline >= cut * 0.8:
        cut = newline
    return text[:cut], True, total
