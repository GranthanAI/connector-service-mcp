"""Parses CONNECTOR_ENCRYPTION_KEYS: "k2:<b64 32 bytes>,k1:<b64>". The first key is current."""

import base64
import binascii
import re
from dataclasses import dataclass, field

KEY_ID = re.compile(r"^[a-z0-9]{1,8}$")


class KeyringError(ValueError):
    """The key configuration is unusable. `problems` lists every one; no key material is ever included."""

    def __init__(self, problems: list[str]) -> None:
        self.problems = problems
        super().__init__("; ".join(problems))


@dataclass(frozen=True)
class Keyring:
    current_id: str
    keys: dict[str, bytes] = field(repr=False)

    def __repr__(self) -> str:
        return f"Keyring(current_id={self.current_id!r}, key_ids={list(self.keys)})"

    @classmethod
    def parse(cls, raw: str) -> "Keyring":
        problems: list[str] = []
        keys: dict[str, bytes] = {}
        items = [i.strip() for i in raw.split(",") if i.strip()]
        if not items:
            raise KeyringError(["CONNECTOR_ENCRYPTION_KEYS is empty"])
        order: list[str] = []
        for position, item in enumerate(items, start=1):
            key_id, sep, b64 = item.partition(":")
            if not sep or not KEY_ID.match(key_id):
                problems.append(
                    f"key {position}: the id must be 1-8 characters of a-z0-9 followed by a colon"
                )
                continue
            if key_id in keys:
                problems.append(f"key {position}: duplicate key id {key_id!r}")
                continue
            try:
                key = base64.b64decode(b64, validate=True)
            except (binascii.Error, ValueError):
                problems.append(f"key {key_id!r}: not valid base64")
                continue
            if len(key) != 32:
                problems.append(f"key {key_id!r}: must decode to exactly 32 bytes")
                continue
            keys[key_id] = key
            order.append(key_id)
        if problems:
            raise KeyringError(problems)
        return cls(current_id=order[0], keys=keys)
