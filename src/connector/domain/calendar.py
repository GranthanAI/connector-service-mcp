"""Calendar rules. The write day is the IST calendar day (Asia/Kolkata), the same as billing's daily limits."""

from datetime import UTC, date, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30), "IST")  # India has no daylight saving time


def ist_day(now: datetime) -> date:
    """The IST calendar date of an aware datetime."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(IST).date()


def seconds_until_ist_midnight(now: datetime) -> int:
    """Whole seconds from `now` to the next IST midnight (at least 1)."""
    local = now.astimezone(IST)
    nxt = datetime.combine(local.date() + timedelta(days=1), datetime.min.time(), tzinfo=IST)
    return max(1, int((nxt.astimezone(UTC) - now.astimezone(UTC)).total_seconds()))
