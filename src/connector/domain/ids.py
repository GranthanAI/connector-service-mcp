"""Typed ids. UUIDs are minted by adapters/ids.py (UUIDv7); the domain only names them."""

from typing import NewType
from uuid import UUID

UserId = NewType("UserId", UUID)
ConnectionId = NewType("ConnectionId", UUID)
ActionId = NewType("ActionId", UUID)
AppId = NewType("AppId", str)
