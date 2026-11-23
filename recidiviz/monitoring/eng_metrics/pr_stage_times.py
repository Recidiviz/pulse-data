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
"""One row per pull request with when it became ready for review.

For example, if two PRs in the latest crawl have these rows (columns abridged):

    pull_requests:
    pr_number  author_login  created_at
    1          alice         2026-10-06 09:00
    2          dependabot    2026-10-06 10:00

    pr_state_intervals:
    pr_number  interval_index  interval_start    interval_end_exclusive  pr_state
    1          0               2026-10-06 09:00  2026-10-06 13:00        draft
    1          1               2026-10-06 13:00  NULL                    ready
    2          0               2026-10-06 10:00  NULL                    ready

...this view returns:

    pr_number  author_kind  ready_at          ready_at_source
    1          human        2026-10-06 13:00  ready_for_review_event
    2          automation   2026-10-06 10:00  opened_ready

PR 1 opened as a draft, so it became ready at the start of its first ready
interval. PR 2 opened ready. Unlike in pr_first_feedback, a PR readied while closed
becomes ready when it reopens. Every PR is a row whatever its author_kind, and a
stage that has not happened has null columns.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Bool,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import (
    PULL_REQUESTS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import author_kind_sql
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    CONVERT_TO_DRAFT_EVENT_TYPE,
    INTERVAL_END_EXCLUSIVE_COLUMN,
    INTERVAL_INDEX_COLUMN,
    INTERVAL_START_COLUMN,
    PR_STATE_COLUMN,
    PR_STATE_INTERVALS_VIEW_BUILDER,
    PR_STATE_READY,
    READY_FOR_REVIEW_EVENT_TYPE,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_STAGE_TIMES_VIEW_ID = "pr_stage_times"

READY_AT_SOURCE_OPENED_READY = "opened_ready"
READY_AT_SOURCE_READY_FOR_REVIEW_EVENT = "ready_for_review_event"

_VIEW_DESCRIPTION = """One row per pull request in the measured repos, from its
latest crawl, with the time it became ready for review. Every PR is a row, labeled
by author_kind; filter to human for headline numbers. Stage columns are null until
the stage completes. Ready time is the start of the PR's first ready interval.
"""

# Names shared by the query's parts: the CTE that holds each PR with its stage
# timestamps, the CTE of its state intervals, and the PR's alias in the final select.
_PR_STAGES_CTE = "pr_stages"
_INTERVALS_CTE = "state_intervals"
_PR_ALIAS = "pr"


def _build_query_template() -> str:
    """Returns the view query template."""
    query_template = f"""
WITH prs AS (
    SELECT
        pull_requests.*
    FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}`
    JOIN `{{project_id}}.{PULL_REQUESTS_ADDRESS.to_str()}` pull_requests
    USING (repository_full_name, pr_number, crawl_id)
),
{_INTERVALS_CTE} AS (
    SELECT
        repository_full_name,
        pr_number,
        {INTERVAL_INDEX_COLUMN},
        {INTERVAL_START_COLUMN},
        {INTERVAL_END_EXCLUSIVE_COLUMN},
        {PR_STATE_COLUMN}
    FROM `{{project_id}}.{PR_STATE_INTERVALS_VIEW_BUILDER.table_for_query.to_str()}`
),
event_counts AS (
    SELECT
        repository_full_name,
        pr_number,
        COUNTIF(timeline_items.item_type = '{READY_FOR_REVIEW_EVENT_TYPE}') AS ready_event_count,
        COUNTIF(timeline_items.item_type = '{CONVERT_TO_DRAFT_EVENT_TYPE}') AS draft_return_count
    FROM prs
    JOIN `{{project_id}}.{TIMELINE_ITEMS_ADDRESS.to_str()}` timeline_items
    USING (repository_full_name, pr_number, crawl_id)
    GROUP BY repository_full_name, pr_number
),
-- A PR that is never ready, such as one closed while a draft, has no ready
-- interval, so its ready_at is NULL.
ready_times AS (
    SELECT
        repository_full_name,
        pr_number,
        MIN(IF({PR_STATE_COLUMN} = '{PR_STATE_READY}', {INTERVAL_START_COLUMN}, NULL)) AS ready_at,
        MAX(IF({INTERVAL_INDEX_COLUMN} = 0, {PR_STATE_COLUMN}, NULL)) AS first_interval_state
    FROM {_INTERVALS_CTE}
    GROUP BY repository_full_name, pr_number
),
{_PR_STAGES_CTE} AS (
    SELECT
        prs.*,
        ready_times.ready_at,
        CASE
            WHEN ready_times.ready_at IS NULL THEN NULL
            WHEN ready_times.first_interval_state = '{PR_STATE_READY}' THEN '{READY_AT_SOURCE_OPENED_READY}'
            ELSE '{READY_AT_SOURCE_READY_FOR_REVIEW_EVENT}'
        END AS ready_at_source,
        IFNULL(event_counts.ready_event_count, 0) AS ready_event_count,
        IFNULL(event_counts.draft_return_count, 0) AS draft_return_count
    FROM prs
    LEFT JOIN ready_times
    USING (repository_full_name, pr_number)
    LEFT JOIN event_counts
    USING (repository_full_name, pr_number)
)
SELECT
    {_PR_ALIAS}.repository_full_name,
    {_PR_ALIAS}.pr_number,
    {_PR_ALIAS}.pr_id,
    CONCAT(
        'https://github.com/', {_PR_ALIAS}.repository_full_name, '/pull/', CAST({_PR_ALIAS}.pr_number AS STRING)
    ) AS pr_url,
    {_PR_ALIAS}.title,
    {_PR_ALIAS}.author_login,
    {_PR_ALIAS}.author_type,
{fix_indent(author_kind_sql(f"{_PR_ALIAS}.author_login", f"{_PR_ALIAS}.author_type"), indent_level=4)} AS author_kind,
    {_PR_ALIAS}.state,
    {_PR_ALIAS}.is_draft,
    {_PR_ALIAS}.base_ref_name,
    {_PR_ALIAS}.head_ref_name,
    {_PR_ALIAS}.is_cross_repository,
    {_PR_ALIAS}.additions,
    {_PR_ALIAS}.deletions,
    {_PR_ALIAS}.changed_files,
    {_PR_ALIAS}.labels,
    {_PR_ALIAS}.crawl_id,
    {_PR_ALIAS}.crawled_at,
    {_PR_ALIAS}.created_at,
    {_PR_ALIAS}.ready_at,
    {_PR_ALIAS}.ready_at_source,
    {_PR_ALIAS}.merged_at,
    {_PR_ALIAS}.closed_at,
    {_PR_ALIAS}.ready_event_count,
    {_PR_ALIAS}.draft_return_count
FROM {_PR_STAGES_CTE} AS {_PR_ALIAS}
"""
    return fix_indent(query_template, indent_level=0)


def _schema() -> list[BigQueryViewColumn]:
    """Returns the view's schema."""
    return [
        String(
            name="repository_full_name",
            description="The repository as owner/name.",
            mode="REQUIRED",
        ),
        Integer(
            name="pr_number",
            description="The pull request number within the repository.",
            mode="REQUIRED",
        ),
        String(
            name="pr_id",
            description="GitHub's node id for the pull request.",
            mode="REQUIRED",
        ),
        String(
            name="pr_url",
            description="Link to the PR on GitHub, for checking a row by hand.",
            mode="REQUIRED",
        ),
        String(
            name="title",
            description="The PR title as of the latest crawl.",
            mode="NULLABLE",
        ),
        String(
            name="author_login",
            description="GitHub login of the PR author. Null for a deleted account.",
            mode="NULLABLE",
        ),
        String(
            name="author_type",
            description="GitHub account type of the author, such as User or Bot.",
            mode="NULLABLE",
        ),
        String(
            name="author_kind",
            description=(
                "human, agent or automation. See author_kind_sql in exclusions.py. "
                "Dashboards filter to human by default."
            ),
            mode="REQUIRED",
        ),
        String(
            name="state",
            description="The PR state as of the latest crawl: OPEN, CLOSED or MERGED.",
            mode="NULLABLE",
        ),
        Bool(
            name="is_draft",
            description="Whether the PR is a draft as of the latest crawl.",
            mode="NULLABLE",
        ),
        String(
            name="base_ref_name",
            description="The branch the PR merges into.",
            mode="NULLABLE",
        ),
        String(
            name="head_ref_name",
            description="The branch the PR merges from.",
            mode="NULLABLE",
        ),
        Bool(
            name="is_cross_repository",
            description="Whether the PR comes from a fork.",
            mode="NULLABLE",
        ),
        Integer(
            name="additions",
            description="Lines added, as GitHub reports them.",
            mode="NULLABLE",
        ),
        Integer(
            name="deletions",
            description="Lines deleted, as GitHub reports them.",
            mode="NULLABLE",
        ),
        Integer(
            name="changed_files",
            description="Number of files the PR changes.",
            mode="NULLABLE",
        ),
        String(
            name="labels",
            description=(
                "The PR's labels as of the latest crawl. The crawler keeps up to 20 "
                "labels; a PR with more has labels in its truncated_connections."
            ),
            mode="REPEATED",
        ),
        String(
            name="crawl_id",
            description="UUID of the latest crawl of the PR. Every child row read by this view has it.",
            mode="REQUIRED",
        ),
        Timestamp(
            name="crawled_at", description="Start time of that crawl.", mode="REQUIRED"
        ),
        Timestamp(
            name="created_at", description="When the PR was opened.", mode="NULLABLE"
        ),
        Timestamp(
            name="ready_at",
            description=(
                "When the PR first became ready for review: the start of its first "
                "ready interval. Null for a PR that was never ready."
            ),
            mode="NULLABLE",
        ),
        String(
            name="ready_at_source",
            description=(
                f"{READY_AT_SOURCE_OPENED_READY} when the PR's first interval is "
                f"ready, else {READY_AT_SOURCE_READY_FOR_REVIEW_EVENT}. Null when "
                "ready_at is null."
            ),
            mode="NULLABLE",
        ),
        Timestamp(
            name="merged_at",
            description="When the PR was merged. Null if it was not.",
            mode="NULLABLE",
        ),
        Timestamp(
            name="closed_at",
            description="When the PR was closed or merged. Null while open.",
            mode="NULLABLE",
        ),
        Integer(
            name="ready_event_count",
            description="Number of ReadyForReviewEvent rows on the PR's timeline.",
            mode="REQUIRED",
        ),
        Integer(
            name="draft_return_count",
            description="Number of ConvertToDraftEvent rows on the PR's timeline.",
            mode="REQUIRED",
        ),
    ]


PR_STAGE_TIMES_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_STAGE_TIMES_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=["repository_full_name"],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_STAGE_TIMES_VIEW_BUILDER.build_and_print()
