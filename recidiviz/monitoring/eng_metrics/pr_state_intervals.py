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
"""One row per span of time a pull request spent ready, in draft, or closed,
built from the timeline events in the PR's latest crawl.

For example, if the latest crawl of two PRs holds these rows (columns abridged):

    pull_requests:
    pr_number  created_at        is_draft
    1          2026-10-05 09:00  false
    2          2026-10-06 10:00  false

    timeline_items:
    pr_number  item_type            occurred_at
    1          ReadyForReviewEvent  2026-10-05 12:00
    1          ConvertToDraftEvent  2026-10-05 15:00
    1          ReadyForReviewEvent  2026-10-06 09:00
    1          ClosedEvent          2026-10-06 14:00
    1          MergedEvent          2026-10-06 14:00

...this view returns:

    pr_number  interval_index  interval_start    interval_end_exclusive  pr_state
    1          0               2026-10-05 09:00  2026-10-05 12:00        draft
    1          1               2026-10-05 12:00  2026-10-05 15:00        ready
    1          2               2026-10-05 15:00  2026-10-06 09:00        draft
    1          3               2026-10-06 09:00  2026-10-06 14:00        ready
    1          4               2026-10-06 14:00  NULL                    closed
    2          0               2026-10-06 10:00  NULL                    ready

PR 1's first draft event is a ReadyForReviewEvent, so it opened as a draft even
though is_draft is false now. Its ClosedEvent and MergedEvent give one closed
interval. Each PR's last interval has no end. PR 2 has no timeline events, so
is_draft decides its one interval.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import (
    PULL_REQUESTS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import sql_string_list
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_STATE_INTERVALS_VIEW_ID = "pr_state_intervals"

REPOSITORY_FULL_NAME_COLUMN = "repository_full_name"
PR_NUMBER_COLUMN = "pr_number"
INTERVAL_INDEX_COLUMN = "interval_index"
INTERVAL_START_COLUMN = "interval_start"
INTERVAL_END_EXCLUSIVE_COLUMN = "interval_end_exclusive"
PR_STATE_COLUMN = "pr_state"

PR_STATE_READY = "ready"
PR_STATE_DRAFT = "draft"
PR_STATE_CLOSED = "closed"

# Values of timeline_items.item_type, the GitHub GraphQL type of each event.
READY_FOR_REVIEW_EVENT_TYPE = "ReadyForReviewEvent"
CONVERT_TO_DRAFT_EVENT_TYPE = "ConvertToDraftEvent"
CLOSED_EVENT_TYPE = "ClosedEvent"
REOPENED_EVENT_TYPE = "ReopenedEvent"
MERGED_EVENT_TYPE = "MergedEvent"

# Events that share an occurred_at apply in this order, after the PR opening:
#   - ConvertToDraftEvent before ReadyForReviewEvent, so a PR drafted and
#     readied in the same second ends ready.
#   - ClosedEvent before ReopenedEvent, so a PR closed and reopened in the same
#     second (a close and reopen to rerun checks) ends open.
#   - MergedEvent last, so a merged PR ends closed.
# Draft and closed are separate flags, so the order between the draft pair and
# the closed events never changes the state a timestamp ends in. The same order
# picks the first draft event, which decides whether the PR opened as a draft.
_SAME_TIMESTAMP_EVENT_ORDER = [
    CONVERT_TO_DRAFT_EVENT_TYPE,
    READY_FOR_REVIEW_EVENT_TYPE,
    CLOSED_EVENT_TYPE,
    REOPENED_EVENT_TYPE,
    MERGED_EVENT_TYPE,
]

_VIEW_DESCRIPTION = """One row per span of time a pull request in the measured
repos spent ready, in draft, or closed, from the timeline events in its latest
crawl. Intervals are half-open: interval_start is in the interval and
interval_end_exclusive is not. The first interval starts at the PR's created_at,
and the last has a null interval_end_exclusive. An event dated before created_at
counts at created_at. A PR opened as a draft if its
first ready or draft event is a ReadyForReviewEvent, or if it has neither and is a
draft now. A closed PR is closed even while it is also a draft. Adjacent intervals
with the same state are merged, and intervals of zero length are dropped.
"""


def _tie_rank_sql(item_type_expr: str) -> str:
    """Returns a SQL CASE expression giving each event type in
    _SAME_TIMESTAMP_EVENT_ORDER its 1-based position in that list.
    """
    whens = "\n".join(
        f"    WHEN '{item_type}' THEN {rank}"
        for rank, item_type in enumerate(_SAME_TIMESTAMP_EVENT_ORDER, start=1)
    )
    return f"CASE {item_type_expr}\n{whens}\nEND"


def _build_query_template() -> str:
    """Returns the view query template."""
    state_event_types = sql_string_list(_SAME_TIMESTAMP_EVENT_ORDER)
    draft_event_types = sql_string_list(
        [READY_FOR_REVIEW_EVENT_TYPE, CONVERT_TO_DRAFT_EVENT_TYPE]
    )
    pr_order = (
        f"PARTITION BY {REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN} "
        "ORDER BY changed_at, tie_rank"
    )
    query_template = f"""
WITH latest_prs AS (
    SELECT
        repository_full_name,
        pr_number,
        crawl_id,
        pull_requests.created_at,
        pull_requests.is_draft
    FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}`
    JOIN `{{project_id}}.{PULL_REQUESTS_ADDRESS.to_str()}` pull_requests
    USING (repository_full_name, pr_number, crawl_id)
    -- GitHub gives every PR a createdAt; without one the first interval has
    -- no start.
    WHERE pull_requests.created_at IS NOT NULL
),
state_events AS (
    SELECT
        repository_full_name,
        pr_number,
        timeline_items.item_type,
        -- An event dated before the PR's created_at applies at created_at, so no
        -- interval starts before the PR opened.
        GREATEST(timeline_items.occurred_at, latest_prs.created_at) AS occurred_at,
{fix_indent(_tie_rank_sql("timeline_items.item_type"), indent_level=8)} AS tie_rank
    FROM latest_prs
    JOIN `{{project_id}}.{TIMELINE_ITEMS_ADDRESS.to_str()}` timeline_items
    USING (repository_full_name, pr_number, crawl_id)
    WHERE timeline_items.item_type IN ({state_event_types})
        -- An event with no time cannot be placed in the timeline.
        AND timeline_items.occurred_at IS NOT NULL
),
first_draft_events AS (
    SELECT
        repository_full_name,
        pr_number,
        item_type AS first_draft_event_type
    FROM state_events
    WHERE item_type IN ({draft_event_types})
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY repository_full_name, pr_number
        ORDER BY occurred_at, tie_rank
    ) = 1
),
-- One row for the PR opening and one per event. Each row sets the draft and
-- closed flags, or leaves a flag NULL when it does not change it.
state_changes AS (
    SELECT
        repository_full_name,
        pr_number,
        latest_prs.created_at AS changed_at,
        0 AS tie_rank,
        IF(
            first_draft_events.first_draft_event_type IS NULL,
            -- A PR with no draft events and no is_draft opened ready.
            IFNULL(latest_prs.is_draft, FALSE),
            first_draft_events.first_draft_event_type = '{READY_FOR_REVIEW_EVENT_TYPE}'
        ) AS sets_draft_to,
        FALSE AS sets_closed_to
    FROM latest_prs
    LEFT JOIN first_draft_events
    USING (repository_full_name, pr_number)

    UNION ALL

    SELECT
        repository_full_name,
        pr_number,
        occurred_at AS changed_at,
        tie_rank,
        CASE item_type
            WHEN '{CONVERT_TO_DRAFT_EVENT_TYPE}' THEN TRUE
            WHEN '{READY_FOR_REVIEW_EVENT_TYPE}' THEN FALSE
        END AS sets_draft_to,
        CASE item_type
            WHEN '{CLOSED_EVENT_TYPE}' THEN TRUE
            WHEN '{MERGED_EVENT_TYPE}' THEN TRUE
            WHEN '{REOPENED_EVENT_TYPE}' THEN FALSE
        END AS sets_closed_to
    FROM state_events
),
-- Two events of one type at one time can sort either way here, but they set
-- the same flags, so the states that come out do not depend on that order.
unmerged_intervals AS (
    SELECT
        repository_full_name,
        pr_number,
        changed_at AS interval_start,
        LEAD(changed_at) OVER ({pr_order}) AS interval_end_exclusive,
        CASE
            WHEN LAST_VALUE(sets_closed_to IGNORE NULLS) OVER (
                {pr_order}
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) THEN '{PR_STATE_CLOSED}'
            WHEN LAST_VALUE(sets_draft_to IGNORE NULLS) OVER (
                {pr_order}
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) THEN '{PR_STATE_DRAFT}'
            ELSE '{PR_STATE_READY}'
        END AS pr_state
    FROM state_changes
),
-- After zero-length intervals are dropped, each PR's intervals have distinct
-- starts and each one ends where the next begins.
nonzero_intervals AS (
    SELECT
        *,
        pr_state IS DISTINCT FROM LAG(pr_state) OVER (
            PARTITION BY repository_full_name, pr_number
            ORDER BY interval_start
        ) AS starts_new_state
    FROM unmerged_intervals
    WHERE interval_end_exclusive IS NULL
        OR interval_end_exclusive > interval_start
),
grouped_intervals AS (
    SELECT
        *,
        COUNTIF(starts_new_state) OVER (
            PARTITION BY repository_full_name, pr_number
            ORDER BY interval_start
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) - 1 AS state_group_index
    FROM nonzero_intervals
)
SELECT
    repository_full_name AS {REPOSITORY_FULL_NAME_COLUMN},
    pr_number AS {PR_NUMBER_COLUMN},
    state_group_index AS {INTERVAL_INDEX_COLUMN},
    MIN(interval_start) AS {INTERVAL_START_COLUMN},
    IF(
        LOGICAL_OR(interval_end_exclusive IS NULL),
        NULL,
        MAX(interval_end_exclusive)
    ) AS {INTERVAL_END_EXCLUSIVE_COLUMN},
    pr_state AS {PR_STATE_COLUMN}
FROM grouped_intervals
GROUP BY repository_full_name, pr_number, state_group_index, pr_state
"""
    return fix_indent(query_template, indent_level=0)


def _schema() -> list[BigQueryViewColumn]:
    """Returns the view's schema."""
    return [
        String(
            name=REPOSITORY_FULL_NAME_COLUMN,
            description="The repository as owner/name.",
            mode="REQUIRED",
        ),
        Integer(
            name=PR_NUMBER_COLUMN,
            description="The pull request number within the repository.",
            mode="REQUIRED",
        ),
        Integer(
            name=INTERVAL_INDEX_COLUMN,
            description=(
                "Position of the interval among the PR's intervals in time order, "
                "starting at 0."
            ),
            mode="REQUIRED",
        ),
        Timestamp(
            name=INTERVAL_START_COLUMN,
            description=(
                "When the PR entered this state. The PR's created_at for the first "
                "interval."
            ),
            mode="REQUIRED",
        ),
        Timestamp(
            name=INTERVAL_END_EXCLUSIVE_COLUMN,
            description=(
                "When the PR left this state, which is the next interval's start. "
                "Null for the PR's current state."
            ),
            mode="NULLABLE",
        ),
        String(
            name=PR_STATE_COLUMN,
            description=(
                f"{PR_STATE_READY}, {PR_STATE_DRAFT} or {PR_STATE_CLOSED}. A PR "
                f"that is closed and a draft at once is {PR_STATE_CLOSED}."
            ),
            mode="REQUIRED",
        ),
    ]


PR_STATE_INTERVALS_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_STATE_INTERVALS_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=[REPOSITORY_FULL_NAME_COLUMN],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_STATE_INTERVALS_VIEW_BUILDER.build_and_print()
