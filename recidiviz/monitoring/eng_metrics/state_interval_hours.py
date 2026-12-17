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
"""A SQL aggregate that measures a wait on a pull request over its
pr_state_intervals rows, so that time in some states, such as draft or closed,
does not count.

For example, a wait from 10:00 to 15:00 on a PR with these intervals:

    interval_start  interval_end_exclusive  pr_state
    09:00           11:00                   ready
    11:00           14:00                   closed
    14:00           NULL                    ready

...is 2.0 hours when only ready intervals count: 10:00 to 11:00 and 14:00 to
15:00.
"""
from recidiviz.monitoring.eng_metrics.business_hours import (
    business_hours_between_sql,
    raw_hours_between_sql,
)
from recidiviz.monitoring.eng_metrics.exclusions import sql_string_list
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    INTERVAL_END_EXCLUSIVE_COLUMN,
    INTERVAL_START_COLUMN,
    PR_STATE_COLUMN,
)
from recidiviz.utils.string_formatting import fix_indent


def interval_hours_sql(
    *,
    stage_cte: str,
    intervals_cte: str,
    states: list[str],
    start_column: str,
    end_column: str,
    business: bool,
) -> str:
    """Returns a FLOAT64 SQL aggregate expression for the hours of one stage of a
    PR, counting only the PR's intervals whose state is in states. Each interval
    is clipped to [start_column, end_column) and the clock is applied to each
    clipped interval, so a paused interval that spans a weekend is never
    subtracted twice. A NULL interval end is open-ended, so it is clipped to
    end_column. The result is NULL when start_column or end_column is NULL, and 0.0
    when no counted interval overlaps the stage.

    The expression must run in a query that joins each stage_cte row to its
    intervals_cte rows and groups by the PR, start_column and end_column. It
    cannot be a correlated subquery, because BigQuery rejects the weekend clock
    inside a correlated subquery that reads another table.

    Args:
        stage_cte: The CTE or alias whose rows hold the stage start and end.
        intervals_cte: The CTE or alias whose rows are the PR's
            pr_state_intervals rows.
        states: The pr_state values to count.
        start_column: The stage_cte column that holds the stage start.
        end_column: The stage_cte column that holds the stage end.
        business: Whether to leave out the weekend window.
    """
    start = f"{stage_cte}.{start_column}"
    end = f"{stage_cte}.{end_column}"
    clipped_start = f"GREATEST({intervals_cte}.{INTERVAL_START_COLUMN}, {start})"
    clipped_end = (
        f"LEAST(IFNULL({intervals_cte}.{INTERVAL_END_EXCLUSIVE_COLUMN}, {end}), {end})"
    )
    hours_sql = (business_hours_between_sql if business else raw_hours_between_sql)(
        clipped_start, clipped_end
    )
    return f"""IF(
    {start} IS NULL OR {end} IS NULL,
    NULL,
    SUM(IF(
        {intervals_cte}.{PR_STATE_COLUMN} IN ({sql_string_list(states)}),
{fix_indent(hours_sql, indent_level=8)},
        0.0
    ))
)"""
