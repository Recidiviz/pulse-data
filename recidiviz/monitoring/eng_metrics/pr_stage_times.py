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
"""One row per pull request with when it reached each stage of its life and how
long each stage took, in raw hours and in business hours.

For example, if two PRs in the latest crawl have these rows (columns abridged):

    pull_requests:
    pr_number  author_login  created_at
    1          alice         2026-10-06 09:00
    2          dependabot    2026-10-06 10:00

    commits (authored_at) for PR 1: 2026-10-05 15:00 and 2026-10-06 08:00

    pr_state_intervals:
    pr_number  interval_index  interval_start    interval_end_exclusive  pr_state
    1          0               2026-10-06 09:00  2026-10-06 13:00        draft
    1          1               2026-10-06 13:00  NULL                    ready
    2          0               2026-10-06 10:00  NULL                    ready

...this view returns:

    pr_number  author_kind  first_commit_at   ready_at          ready_at_source         coding_hours  draft_hours
    1          human        2026-10-05 15:00  2026-10-06 13:00  ready_for_review_event  18.0          4.0
    2          automation   NULL              2026-10-06 10:00  opened_ready            NULL          0.0

PR 1 opened as a draft, so it became ready at the start of its first ready
interval, and its draft time is the draft interval's length. PR 2 has no commits,
so its coding columns are null. Every PR is a row whatever its author_kind, and a
stage that has not finished has null columns. Each hours column has a
"_business_hours" twin that leaves out the weekend window (see business_hours.py).
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Bool,
    Float,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import (
    COMMITS_ADDRESS,
    ISSUE_COMMENTS_ADDRESS,
    PULL_REQUESTS_ADDRESS,
    REVIEWS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.business_hours import (
    business_hours_between_sql,
    raw_hours_between_sql,
)
from recidiviz.monitoring.eng_metrics.dataset_config import (
    ENG_METRICS_DATASET,
    GITHUB_EVENTS_ARCHIVE_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.exclusions import (
    PRAuthorKind,
    author_kind_sql,
    sql_string_list,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    CONVERT_TO_DRAFT_EVENT_TYPE,
    INTERVAL_END_EXCLUSIVE_COLUMN,
    INTERVAL_INDEX_COLUMN,
    INTERVAL_START_COLUMN,
    PR_STATE_COLUMN,
    PR_STATE_DRAFT,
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

FEEDBACK_KIND_REVIEW = "review"
FEEDBACK_KIND_ISSUE_COMMENT = "issue_comment"

# Value of reviews.state for an approving review.
REVIEW_STATE_APPROVED = "APPROVED"

_VIEW_DESCRIPTION = """One row per pull request in the measured repos, from its
latest crawl, with the time it entered each stage and how long each stage took in
raw hours and business hours. Every PR is a row, labeled by author_kind; filter to
human for headline numbers. Stage columns are null until the stage completes.
Ready time is the start of the PR's first ready interval. First feedback is the
earliest human review or comment that arrives while the PR is ready and open, and
pickup is the ready time spent waiting for it. The first approval is the earliest
human approval at or after that feedback, and no later than the merge. Durations
are summed over the PR's ready, draft and closed intervals (see
pr_state_intervals) clipped to the stage, and the weekend window is applied to
each interval, so closed time pauses the clock. The three stage durations can
add up to less than cycle_hours, because pickup leaves out draft time and cycle
counts it. A null first approval means no counted human approval: for example a
TBR merge, or a PR whose only approval came while it was a draft before any
feedback.

pr_first_feedback also reports first feedback, and the two can disagree. It reads
webhook delivery times from the archived events, counts an inline review comment
at its created_at, and counts feedback at or after the first ready event even
while the PR is in draft. This view reads the crawl, treats a PR
readied while closed as ready when it reopens, ignores inline review comments
because their review carries the time, and counts feedback only while the PR is
ready and open.
"""

# Names shared by the query's parts: the CTEs that _interval_hours_sql reads, one
# with the PR row and its stage timestamps and one with the PR's state intervals,
# and the PR's alias in the final select.
_PR_STAGES_CTE = "pr_stages"
_INTERVALS_CTE = "state_intervals"
_PR_ALIAS = "pr"

# Webhook delivery can lag GitHub by a few minutes, so a branch pushed and opened
# as a PR within seconds can be delivered after created_at. When no create event
# is at or before created_at, the earliest one delivered up to this long after it
# counts as the branch's creation. branch_created_at is for comparison only, so
# the slack does not affect any duration.
_BRANCH_CREATE_DELIVERY_LAG_MINUTES = 5


def _is_not_pr_author_sql(*, login: str, pr_author_login: str) -> str:
    """Returns a SQL condition that is false only when login and pr_author_login
    are both non-null and equal. A null login is a deleted account, so a review
    from a deleted account counts even when the PR author is also deleted.
    """
    return f"({login} IS NULL OR {pr_author_login} IS NULL OR {login} != {pr_author_login})"


def _interval_hours_sql(
    *, states: list[str], start_column: str, end_column: str, business: bool
) -> str:
    """Returns a FLOAT64 SQL aggregate expression for the hours of one stage of a
    PR, counting only the PR's intervals whose state is in states. Each interval
    is clipped to [start_column, end_column) and the clock is applied to each
    clipped interval, so a paused interval that spans a weekend is never
    subtracted twice. A NULL interval end is open-ended, so it is clipped to
    end_column. The result is NULL when start_column or end_column is NULL, and 0.0
    when no counted interval overlaps the stage.

    The expression must run in a query that joins each _PR_STAGES_CTE row to its
    _INTERVALS_CTE rows and groups by the PR, start_column and end_column. It
    cannot be a correlated subquery, because BigQuery rejects the weekend clock
    inside a correlated subquery that reads another table.

    Args:
        states: The pr_state values to count.
        start_column: The _PR_STAGES_CTE column that holds the stage start.
        end_column: The _PR_STAGES_CTE column that holds the stage end.
        business: Whether to leave out the weekend window.
    """
    start = f"{_PR_STAGES_CTE}.{start_column}"
    end = f"{_PR_STAGES_CTE}.{end_column}"
    clipped_start = f"GREATEST({_INTERVALS_CTE}.{INTERVAL_START_COLUMN}, {start})"
    clipped_end = (
        f"LEAST(IFNULL({_INTERVALS_CTE}.{INTERVAL_END_EXCLUSIVE_COLUMN}, {end}), {end})"
    )
    hours_sql = (business_hours_between_sql if business else raw_hours_between_sql)(
        clipped_start, clipped_end
    )
    return f"""IF(
    {start} IS NULL OR {end} IS NULL,
    NULL,
    SUM(IF(
        {_INTERVALS_CTE}.{PR_STATE_COLUMN} IN ({sql_string_list(states)}),
{fix_indent(hours_sql, indent_level=8)},
        0.0
    ))
)"""


def _build_query_template() -> str:
    """Returns the view query template."""
    # Draft time and ready time both count toward every stage except pickup, and
    # closed time never counts.
    open_states = [PR_STATE_READY, PR_STATE_DRAFT]
    # Pickup pauses draft time too: a PR in draft is not waiting on a reviewer.
    pickup_states = [PR_STATE_READY]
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
first_commits AS (
    SELECT
        repository_full_name,
        pr_number,
        MIN(commits.authored_at) AS first_commit_at
    FROM prs
    JOIN `{{project_id}}.{COMMITS_ADDRESS.to_str()}` commits
    USING (repository_full_name, pr_number, crawl_id)
    GROUP BY repository_full_name, pr_number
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
-- Feedback is a submitted review or a conversation comment. Inline review
-- comments are covered by their review, because they reach the PR author when
-- the review is submitted. A PENDING review does not count. Each row's kind_rank
-- orders kinds that share a timestamp.
feedback AS (
    SELECT
        repository_full_name,
        pr_number,
        reviews.submitted_at AS feedback_at,
        reviews.author_login AS feedback_login,
        reviews.author_type AS feedback_type,
        prs.author_login AS pr_author_login,
        '{FEEDBACK_KIND_REVIEW}' AS feedback_kind,
        1 AS kind_rank
    FROM prs
    JOIN `{{project_id}}.{REVIEWS_ADDRESS.to_str()}` reviews
    USING (repository_full_name, pr_number, crawl_id)
    -- A PENDING review has no submitted_at.
    WHERE reviews.submitted_at IS NOT NULL

    UNION ALL

    SELECT
        repository_full_name,
        pr_number,
        issue_comments.created_at,
        issue_comments.author_login,
        issue_comments.author_type,
        prs.author_login,
        '{FEEDBACK_KIND_ISSUE_COMMENT}',
        2
    FROM prs
    JOIN `{{project_id}}.{ISSUE_COMMENTS_ADDRESS.to_str()}` issue_comments
    USING (repository_full_name, pr_number, crawl_id)
),
-- Only feedback that arrives while the PR is ready and open ends the wait, so
-- feedback in a draft or closed interval is skipped and the clock keeps running.
-- Intervals are half-open, so feedback at an interval's start counts and
-- feedback at its end does not. On a PR an agent opened, a comment from the
-- person running the agent counts, because the crawl does not record who started
-- the agent.
first_feedback AS (
    SELECT
        feedback.repository_full_name,
        feedback.pr_number,
        feedback.feedback_at AS first_feedback_at,
        feedback.feedback_login AS first_feedback_login,
        feedback.feedback_kind AS first_feedback_kind
    FROM feedback
    JOIN {_INTERVALS_CTE}
    USING (repository_full_name, pr_number)
    WHERE {_INTERVALS_CTE}.{PR_STATE_COLUMN} = '{PR_STATE_READY}'
        AND feedback.feedback_at >= {_INTERVALS_CTE}.{INTERVAL_START_COLUMN}
        AND (
            {_INTERVALS_CTE}.{INTERVAL_END_EXCLUSIVE_COLUMN} IS NULL
            OR feedback.feedback_at < {_INTERVALS_CTE}.{INTERVAL_END_EXCLUSIVE_COLUMN}
        )
        AND ({author_kind_sql("feedback.feedback_login", "feedback.feedback_type")}) = '{PRAuthorKind.HUMAN.value}'
        AND {_is_not_pr_author_sql(login="feedback.feedback_login", pr_author_login="feedback.pr_author_login")}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY feedback.repository_full_name, feedback.pr_number
        ORDER BY feedback.feedback_at, feedback.kind_rank, feedback.feedback_login
    ) = 1
),
-- A comparison column only: no duration reads it. The archive's create event
-- for the head branch is the latest one at or before created_at, so a branch
-- name reused after an earlier PR matches its own creation. Webhook delivery can
-- lag, so when there is none, the earliest one delivered within the lag
-- allowance after created_at counts. A PR from a fork is skipped, because its
-- branch lives in the fork and a same-named branch in this repo would be a
-- different branch.
branch_creates AS (
    SELECT
        prs.repository_full_name,
        prs.pr_number,
        archive.event_timestamp_ts AS branch_created_at
    FROM prs
    JOIN `{{project_id}}.{GITHUB_EVENTS_ARCHIVE_ADDRESS.to_str()}` archive
    ON archive.repository_full_name = prs.repository_full_name
        AND archive.github_event_type = 'create'
        AND JSON_VALUE(archive.webhook_payload, '$.ref_type') = 'branch'
        AND JSON_VALUE(archive.webhook_payload, '$.ref') = prs.head_ref_name
        AND archive.event_timestamp_ts <= TIMESTAMP_ADD(prs.created_at, INTERVAL {_BRANCH_CREATE_DELIVERY_LAG_MINUTES} MINUTE)
    WHERE NOT IFNULL(prs.is_cross_repository, FALSE)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY prs.repository_full_name, prs.pr_number
        ORDER BY
            archive.event_timestamp_ts <= prs.created_at DESC,
            IF(archive.event_timestamp_ts <= prs.created_at, archive.event_timestamp_ts, NULL) DESC,
            archive.event_timestamp_ts,
            archive.delivery_id
    ) = 1
),
-- An approval before first_feedback_at was given while the PR was in draft or
-- closed, which the first feedback rule ignores, so it is ignored here too and
-- review time is never negative. An approval after the first feedback counts
-- whether the PR is ready, draft or closed, since rework in draft is part of
-- review. An approval after the merge did not gate the merge, so a merged PR
-- whose only human approval came afterward has no first approval. A null first
-- approval therefore means no counted human approval: for example a TBR merge,
-- or a PR whose only approval came while it was a draft before any feedback.
first_approvals AS (
    SELECT
        reviews.repository_full_name,
        reviews.pr_number,
        reviews.submitted_at AS first_approval_at,
        reviews.author_login AS first_approval_login
    FROM prs
    JOIN first_feedback
    USING (repository_full_name, pr_number)
    JOIN `{{project_id}}.{REVIEWS_ADDRESS.to_str()}` reviews
    USING (repository_full_name, pr_number, crawl_id)
    WHERE reviews.state = '{REVIEW_STATE_APPROVED}'
        AND reviews.submitted_at >= first_feedback.first_feedback_at
        AND (prs.merged_at IS NULL OR reviews.submitted_at <= prs.merged_at)
        AND ({author_kind_sql("reviews.author_login", "reviews.author_type")}) = '{PRAuthorKind.HUMAN.value}'
        AND {_is_not_pr_author_sql(login="reviews.author_login", pr_author_login="prs.author_login")}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY reviews.repository_full_name, reviews.pr_number
        ORDER BY reviews.submitted_at, reviews.review_id
    ) = 1
),
{_PR_STAGES_CTE} AS (
    SELECT
        prs.*,
        first_commits.first_commit_at,
        branch_creates.branch_created_at,
        ready_times.ready_at,
        CASE
            WHEN ready_times.ready_at IS NULL THEN NULL
            WHEN ready_times.first_interval_state = '{PR_STATE_READY}' THEN '{READY_AT_SOURCE_OPENED_READY}'
            ELSE '{READY_AT_SOURCE_READY_FOR_REVIEW_EVENT}'
        END AS ready_at_source,
        first_feedback.first_feedback_at,
        first_feedback.first_feedback_login,
        first_feedback.first_feedback_kind,
        first_approvals.first_approval_at,
        first_approvals.first_approval_login,
        IFNULL(event_counts.ready_event_count, 0) AS ready_event_count,
        IFNULL(event_counts.draft_return_count, 0) AS draft_return_count
    FROM prs
    LEFT JOIN first_commits
    USING (repository_full_name, pr_number)
    LEFT JOIN branch_creates
    USING (repository_full_name, pr_number)
    LEFT JOIN ready_times
    USING (repository_full_name, pr_number)
    LEFT JOIN event_counts
    USING (repository_full_name, pr_number)
    LEFT JOIN first_feedback
    USING (repository_full_name, pr_number)
    LEFT JOIN first_approvals
    USING (repository_full_name, pr_number)
),
-- One row per PR with the hours of each stage that is measured over its state
-- intervals. The stage timestamps have one value per PR, so grouping by them
-- keeps one row per PR.
stage_hours AS (
    SELECT
        repository_full_name,
        pr_number,
{fix_indent(_interval_hours_sql(states=open_states, start_column="created_at", end_column="ready_at", business=False), indent_level=8)} AS draft_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="created_at", end_column="ready_at", business=True), indent_level=8)} AS draft_business_hours,
{fix_indent(_interval_hours_sql(states=pickup_states, start_column="ready_at", end_column="first_feedback_at", business=False), indent_level=8)} AS pickup_hours,
{fix_indent(_interval_hours_sql(states=pickup_states, start_column="ready_at", end_column="first_feedback_at", business=True), indent_level=8)} AS pickup_business_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="first_feedback_at", end_column="first_approval_at", business=False), indent_level=8)} AS review_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="first_feedback_at", end_column="first_approval_at", business=True), indent_level=8)} AS review_business_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="first_approval_at", end_column="merged_at", business=False), indent_level=8)} AS merge_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="first_approval_at", end_column="merged_at", business=True), indent_level=8)} AS merge_business_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="ready_at", end_column="merged_at", business=False), indent_level=8)} AS cycle_hours,
{fix_indent(_interval_hours_sql(states=open_states, start_column="ready_at", end_column="merged_at", business=True), indent_level=8)} AS cycle_business_hours
    FROM {_PR_STAGES_CTE}
    LEFT JOIN {_INTERVALS_CTE}
    USING (repository_full_name, pr_number)
    GROUP BY
        repository_full_name,
        pr_number,
        {_PR_STAGES_CTE}.created_at,
        {_PR_STAGES_CTE}.ready_at,
        {_PR_STAGES_CTE}.first_feedback_at,
        {_PR_STAGES_CTE}.first_approval_at,
        {_PR_STAGES_CTE}.merged_at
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
    {_PR_ALIAS}.first_commit_at,
    {_PR_ALIAS}.branch_created_at,
    {_PR_ALIAS}.created_at,
    {_PR_ALIAS}.ready_at,
    {_PR_ALIAS}.ready_at_source,
    {_PR_ALIAS}.first_feedback_at,
    {_PR_ALIAS}.first_feedback_login,
    {_PR_ALIAS}.first_feedback_kind,
    {_PR_ALIAS}.first_approval_at,
    {_PR_ALIAS}.first_approval_login,
    {_PR_ALIAS}.merged_at,
    {_PR_ALIAS}.closed_at,
    {_PR_ALIAS}.ready_event_count,
    {_PR_ALIAS}.draft_return_count,
    -- The PR does not exist before created_at, so the coding stage has no
    -- intervals to clip and uses the plain clock. Coding hours are NULL when the
    -- first commit is after created_at, as with a reset author date.
    IF(
        {_PR_ALIAS}.first_commit_at <= {_PR_ALIAS}.created_at,
        {raw_hours_between_sql(f"{_PR_ALIAS}.first_commit_at", f"{_PR_ALIAS}.created_at")},
        NULL
    ) AS coding_hours,
    IF(
        {_PR_ALIAS}.first_commit_at <= {_PR_ALIAS}.created_at,
        {business_hours_between_sql(f"{_PR_ALIAS}.first_commit_at", f"{_PR_ALIAS}.created_at")},
        NULL
    ) AS coding_business_hours,
    stage_hours.draft_hours,
    stage_hours.draft_business_hours,
    stage_hours.pickup_hours,
    stage_hours.pickup_business_hours,
    stage_hours.review_hours,
    stage_hours.review_business_hours,
    stage_hours.merge_hours,
    stage_hours.merge_business_hours,
    stage_hours.cycle_hours,
    stage_hours.cycle_business_hours
FROM {_PR_STAGES_CTE} AS {_PR_ALIAS}
JOIN stage_hours
USING (repository_full_name, pr_number)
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
            name="first_commit_at",
            description=(
                "The earliest authored time among the PR's commits. Authored, not "
                "committed, because a rebase changes the committed time. Null when "
                "the PR has no commits."
            ),
            mode="NULLABLE",
        ),
        Timestamp(
            name="branch_created_at",
            description=(
                "When the webhook archive recorded the creation of the PR's head "
                "branch: the latest branch create event for that name at or before "
                "created_at or, when there is none, the earliest one delivered up "
                f"to {_BRANCH_CREATE_DELIVERY_LAG_MINUTES} minutes after it, to "
                "allow for webhook delivery lag. For comparison with "
                "first_commit_at only; no duration uses it. Null when the archive "
                "has no such event, such as during the 2026-03-26 to 2026-07-23 "
                "webhook gap, and for PRs from forks."
            ),
            mode="NULLABLE",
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
            name="first_feedback_at",
            description=(
                "The earliest submitted review or conversation comment from a human "
                "who is not the PR author, arriving while the PR was ready and "
                "open. Feedback in a draft or closed interval does not count. On a "
                "PR an agent opened, a comment from the person running the agent "
                "counts as feedback, because the crawl does not record who started "
                "the agent. Null until then."
            ),
            mode="NULLABLE",
        ),
        String(
            name="first_feedback_login",
            description="GitHub login of whoever gave the first feedback.",
            mode="NULLABLE",
        ),
        String(
            name="first_feedback_kind",
            description=(
                f"{FEEDBACK_KIND_REVIEW} or {FEEDBACK_KIND_ISSUE_COMMENT}. A tie at one "
                f"timestamp goes to {FEEDBACK_KIND_REVIEW}."
            ),
            mode="NULLABLE",
        ),
        Timestamp(
            name="first_approval_at",
            description=(
                "The earliest APPROVED review from a human who is not the PR "
                "author, submitted at or after first_feedback_at and, for a merged "
                "PR, at or before merged_at. Dismissed approvals do not count. "
                "Null when there is no counted human approval: for example a TBR "
                "merge, or a PR whose only approval came while it was a draft "
                "before any feedback."
            ),
            mode="NULLABLE",
        ),
        String(
            name="first_approval_login",
            description="GitHub login of whoever gave the first approval.",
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
        Float(
            name="coding_hours",
            description=(
                "Hours from first_commit_at to created_at: the time from the first "
                "commit to the PR being opened. A lower bound, since work before the "
                "first commit is invisible to git. Null without a commit, or when "
                "the first commit is after created_at."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="coding_business_hours",
            description="coding_hours outside the weekend window.",
            mode="NULLABLE",
        ),
        Float(
            name="draft_hours",
            description=(
                "Hours in draft from created_at to ready_at, with closed time "
                "removed. 0 for a PR that opened ready. Null for a PR that was never "
                "ready."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="draft_business_hours",
            description="draft_hours outside the weekend window.",
            mode="NULLABLE",
        ),
        Float(
            name="pickup_hours",
            description=(
                "Hours the PR waited for first_feedback_at while ready and open, "
                "from ready_at. Draft and closed time pause the clock. Null when "
                "there is no first feedback."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="pickup_business_hours",
            description="pickup_hours outside the weekend window.",
            mode="NULLABLE",
        ),
        Float(
            name="review_hours",
            description=(
                "Hours from first_feedback_at to first_approval_at, counting ready "
                "and draft time and pausing for closed time. Zero when the approval "
                "is the first feedback. Null when first_approval_at is null."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="review_business_hours",
            description="review_hours outside the weekend window.",
            mode="NULLABLE",
        ),
        Float(
            name="merge_hours",
            description=(
                "Hours from first_approval_at to merged_at, counting ready and "
                "draft time and pausing for closed time. Null when first_approval_at "
                "is null: no counted human approval, for example a TBR merge, or a "
                "PR whose only approval came while it was a draft before any "
                "feedback."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="merge_business_hours",
            description="merge_hours outside the weekend window.",
            mode="NULLABLE",
        ),
        Float(
            name="cycle_hours",
            description=(
                "Hours from ready_at to merged_at, counting ready and draft time "
                "and pausing for closed time. Null for a PR that is not merged. "
                "Pickup, review and merge hours can add up to less than this, "
                "because pickup leaves out draft time and this counts it."
            ),
            mode="NULLABLE",
        ),
        Float(
            name="cycle_business_hours",
            description="cycle_hours outside the weekend window.",
            mode="NULLABLE",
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
