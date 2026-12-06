"""What to do with a tool call (LLD 4.6): run it, ask the user first, or refuse."""

from enum import StrEnum

from connector.connectors.domain import Risk, ToolSpec
from connector.platform.limits import UNLIMITED, PlanLimits, can_write


class Decision(StrEnum):
    RUN = "run"
    CONFIRM = "confirm"
    REFUSE = "refuse"


def decide_call(
    tool: ToolSpec, limits: PlanLimits, writes_today: int
) -> tuple[Decision, str | None]:
    """(decision, reason). Read tools run. Write tools need the plan to allow writes and the day's count to be
    under the limit, and then need the user's approval (CONFIRM). The reason is an error code for REFUSE."""
    if tool.risk is Risk.READ:
        return Decision.RUN, None
    if not can_write(limits):
        return Decision.REFUSE, "WRITE_NOT_IN_PLAN"
    cap = limits.connector_writes_per_day
    if cap != UNLIMITED and writes_today >= cap:
        return Decision.REFUSE, "WRITE_LIMIT_REACHED"
    return Decision.CONFIRM, None
