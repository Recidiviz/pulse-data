# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2026 Recidiviz, Inc.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
# =============================================================================
"""Tests for the weekend clock SQL helpers in business_hours.py."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from recidiviz.monitoring.eng_metrics.business_hours import (
    business_hours_between_sql,
    raw_hours_between_sql,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_PACIFIC = ZoneInfo("America/Los_Angeles")


def _pacific(year: int, month: int, day: int, hour: int, minute: int = 0) -> datetime:
    """Returns the UTC instant of a Pacific wall-clock time.

    Converting each instant to UTC before it reaches the query keeps DST in the
    expected values: Python ignores DST when subtracting two datetimes that share
    one ZoneInfo, so the tests never do that.
    """
    return datetime(year, month, day, hour, minute, tzinfo=_PACIFIC).astimezone(
        timezone.utc
    )


class BusinessHoursSqlTest(BigQueryEmulatorTestCase):
    """Tests for business_hours_between_sql and raw_hours_between_sql."""

    def _run_hours_query_test(
        self,
        *,
        start_ts: datetime | None,
        end_ts: datetime | None,
        expected_business_hours: float | None,
        expected_raw_hours: float | None,
    ) -> None:
        start_literal = "NULL" if start_ts is None else f"TIMESTAMP '{start_ts}'"
        end_literal = "NULL" if end_ts is None else f"TIMESTAMP '{end_ts}'"
        self.run_query_test(
            query_str=f"""
SELECT
    {business_hours_between_sql("start_ts", "end_ts")} AS business_hours,
    {raw_hours_between_sql("start_ts", "end_ts")} AS raw_hours
FROM (
    SELECT
        CAST({start_literal} AS TIMESTAMP) AS start_ts,
        CAST({end_literal} AS TIMESTAMP) AS end_ts
)
""",
            expected_result=[
                {
                    "business_hours": expected_business_hours,
                    "raw_hours": expected_raw_hours,
                }
            ],
        )

    def test_weekday(self) -> None:
        # Tue 09:00 to Tue 13:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 6, 9),
            end_ts=_pacific(2026, 10, 6, 13),
            expected_business_hours=4.0,
            expected_raw_hours=4.0,
        )

    def test_night_counts(self) -> None:
        # Tue 17:00 to Wed 10:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 6, 17),
            end_ts=_pacific(2026, 10, 7, 10),
            expected_business_hours=17.0,
            expected_raw_hours=17.0,
        )

    def test_friday_afternoon_to_monday_morning(self) -> None:
        # Fri 14:00 to Mon 07:00: 8 hours before the window and 6 after it.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 9, 14),
            end_ts=_pacific(2026, 10, 12, 7),
            expected_business_hours=14.0,
            expected_raw_hours=65.0,
        )

    def test_inside_window_is_zero(self) -> None:
        # Sat 12:00 to Sat 15:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 10, 12),
            end_ts=_pacific(2026, 10, 10, 15),
            expected_business_hours=0.0,
            expected_raw_hours=3.0,
        )

    def test_exactly_the_window_is_zero(self) -> None:
        # Fri 22:00 to Mon 01:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 9, 22),
            end_ts=_pacific(2026, 10, 12, 1),
            expected_business_hours=0.0,
            expected_raw_hours=51.0,
        )

    def test_starts_inside_window(self) -> None:
        # Sat 12:00 to Mon 03:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 10, 12),
            end_ts=_pacific(2026, 10, 12, 3),
            expected_business_hours=2.0,
            expected_raw_hours=39.0,
        )

    def test_starts_inside_window_on_monday(self) -> None:
        # Mon 00:30 to Mon 03:00: the first 30 minutes are the end of the window.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 12, 0, 30),
            end_ts=_pacific(2026, 10, 12, 3),
            expected_business_hours=2.0,
            expected_raw_hours=2.5,
        )

    def test_ends_inside_window(self) -> None:
        # Fri 20:00 to Sat 10:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 9, 20),
            end_ts=_pacific(2026, 10, 10, 10),
            expected_business_hours=2.0,
            expected_raw_hours=14.0,
        )

    def test_two_weekends(self) -> None:
        # Fri 12:00 to the next Fri 23:00: one full window and 1 hour of the next.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 9, 12),
            end_ts=_pacific(2026, 10, 16, 23),
            expected_business_hours=127.0,
            expected_raw_hours=179.0,
        )

    def test_dst_end_makes_a_52_hour_window(self) -> None:
        # Fri 12:00 to Mon 12:00 across 2026-11-01, when clocks fall back.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 30, 12),
            end_ts=_pacific(2026, 11, 2, 12),
            expected_business_hours=21.0,
            expected_raw_hours=73.0,
        )

    def test_dst_start_makes_a_50_hour_window(self) -> None:
        # Fri 12:00 to Mon 12:00 across 2027-03-14, when clocks spring forward.
        self._run_hours_query_test(
            start_ts=_pacific(2027, 3, 12, 12),
            end_ts=_pacific(2027, 3, 15, 12),
            expected_business_hours=21.0,
            expected_raw_hours=71.0,
        )

    def test_end_before_start_is_zero(self) -> None:
        # Tue 13:00 to Tue 09:00.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 6, 13),
            end_ts=_pacific(2026, 10, 6, 9),
            expected_business_hours=0.0,
            expected_raw_hours=0.0,
        )

    def test_null_end_is_null(self) -> None:
        # Tue 09:00 to NULL.
        self._run_hours_query_test(
            start_ts=_pacific(2026, 10, 6, 9),
            end_ts=None,
            expected_business_hours=None,
            expected_raw_hours=None,
        )

    def test_null_start_is_null(self) -> None:
        # NULL to Tue 09:00.
        self._run_hours_query_test(
            start_ts=None,
            end_ts=_pacific(2026, 10, 6, 9),
            expected_business_hours=None,
            expected_raw_hours=None,
        )
