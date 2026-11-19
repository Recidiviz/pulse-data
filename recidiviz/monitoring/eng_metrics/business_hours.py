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
"""SQL expressions that measure the hours between two timestamps, with and
without the weekend.

Business hours are every hour except a weekly window from Friday 22:00 to
Monday 01:00 Pacific time, when it is the weekend for the whole team from ET to
PT. Nights and holidays count. For example (Pacific wall times):

    start             end               raw_hours  business_hours
    Tue 09:00         Tue 13:00         4.0        4.0
    Fri 14:00         Mon 07:00         65.0       14.0
    Sat 12:00         Sat 15:00         3.0        0.0

The window edges are Pacific wall-clock times, so the window is 52 hours long
on the weekend that DST ends and 50 hours on the weekend it starts. Both
expressions count whole seconds, so any fraction of a second is dropped.
"""

WEEKEND_TIME_ZONE: str = "America/Los_Angeles"


def raw_hours_between_sql(start_expr: str, end_expr: str) -> str:
    """Returns a FLOAT64 SQL expression for the hours from start_expr to
    end_expr: 0.0 when the end is at or before the start, and NULL when either
    is NULL.
    """
    return f"GREATEST(TIMESTAMP_DIFF({end_expr}, {start_expr}, SECOND), 0) / 3600.0"


def business_hours_between_sql(start_expr: str, end_expr: str) -> str:
    """Returns a FLOAT64 SQL expression for the hours in [start, end) that fall
    outside every weekend window: 0.0 when the end is at or before the start,
    and NULL when either is NULL.

    The expression holds a correlated subquery over an array built from its
    inputs. BigQuery accepts it in a SELECT list or inside an aggregate such as
    SUM when both inputs are columns of the current row. It must not sit inside a
    correlated subquery that reads another table, which BigQuery rejects.

    Args:
        start_expr: A SQL TIMESTAMP expression for the start, usually a column
            name. It appears several times in the result, so keep it cheap.
        end_expr: A SQL TIMESTAMP expression for the end, used the same way.
    """
    window_start = f"TIMESTAMP(DATETIME(friday, TIME(22, 0, 0)), '{WEEKEND_TIME_ZONE}')"
    window_end = (
        "TIMESTAMP(DATETIME(DATE_ADD(friday, INTERVAL 3 DAY), TIME(1, 0, 0)), "
        f"'{WEEKEND_TIME_ZONE}')"
    )
    # A window that holds the start began on a Friday up to 3 days before the
    # start's Pacific date, so the Friday list starts 3 days early. DAYOFWEEK
    # counts from Sunday as 1, so Friday is 6.
    return f"""GREATEST(
    TIMESTAMP_DIFF({end_expr}, {start_expr}, SECOND) - (
        SELECT IFNULL(SUM(GREATEST(TIMESTAMP_DIFF(
            LEAST({end_expr}, {window_end}),
            GREATEST({start_expr}, {window_start}),
            SECOND
        ), 0)), 0)
        FROM UNNEST(GENERATE_DATE_ARRAY(
            DATE_SUB(DATE({start_expr}, '{WEEKEND_TIME_ZONE}'), INTERVAL 3 DAY),
            DATE({end_expr}, '{WEEKEND_TIME_ZONE}')
        )) AS friday
        WHERE EXTRACT(DAYOFWEEK FROM friday) = 6
    ),
    0
) / 3600.0"""
