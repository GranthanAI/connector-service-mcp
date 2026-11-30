"""Models for the internal routes (LLD 7.3). The tool models (list and call) arrive in Phase 6."""

from pydantic import BaseModel


class PingOut(BaseModel):
    caller: str
