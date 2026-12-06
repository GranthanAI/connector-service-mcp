from datetime import UTC, date, datetime

import pytest

from connector.platform.calendar import IST, ist_day, seconds_until_ist_midnight


def test_the_write_day_is_the_ist_calendar_day() -> None:
    assert ist_day(datetime(2026, 12, 1, 18, 29, tzinfo=UTC)) == date(2026, 12, 1)  # 23:59 IST
    assert ist_day(datetime(2026, 12, 1, 18, 30, tzinfo=UTC)) == date(2026, 12, 2)  # 00:00 IST
    assert ist_day(datetime(2026, 12, 1, 0, 0, tzinfo=IST)) == date(2026, 12, 1)
    with pytest.raises(ValueError):
        ist_day(datetime(2026, 12, 1))


def test_seconds_until_ist_midnight() -> None:
    assert seconds_until_ist_midnight(datetime(2026, 12, 1, 18, 29, 0, tzinfo=UTC)) == 60
    assert seconds_until_ist_midnight(datetime(2026, 12, 1, 18, 30, 0, tzinfo=UTC)) == 86400
    assert seconds_until_ist_midnight(datetime(2026, 12, 1, 18, 29, 59, tzinfo=UTC)) == 1
