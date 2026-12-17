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
"""One row per review request on a pull request, to a person or to a team, with
how the reviewer was asked, the request's review round, and the review that
answered it.

For example, if a ready PR by erin has these timeline_items rows in its latest
crawl (columns abridged):

    item_type                  occurred_at  requested_reviewer_login  requested_team_slug
    ReviewRequestedEvent       10:00:00     NULL                      team-a
    ReviewRequestRemovedEvent  10:00:01     NULL                      team-a
    ReviewRequestedEvent       10:00:01     alice                     NULL
    ReviewRequestedEvent       10:00:01     bob                       NULL
    ReviewRequestedEvent       10:30:01     dave                      NULL
    ReviewRequestedEvent       10:30:01     NULL                      team-b

...and alice submits the only review at 11:00:01, this view returns (columns
abridged):

    request_index  requested_login  requested_team_slug  request_source  assigned_from_team_slug  auto_assigned  review_round
    1              NULL             team-a               team            NULL                     true           NULL
    2              alice            NULL                 routed          team-a                   NULL           1
    3              bob              NULL                 routed          team-a                   NULL           1
    4              dave             NULL                 named           NULL                     NULL           1
    5              NULL             team-b               team            NULL                     false          NULL

...with these answer columns (columns abridged):

    request_index  answered_at  answered_by_login  response_hours
    1              NULL         NULL               NULL
    2              11:00:01     alice              1.0
    3              NULL         NULL               NULL
    4              NULL         NULL               NULL
    5              11:00:01     alice              0.5

GitHub removed team-a's request a second after it was made, so it swapped the team
for alice and bob, and they are routed from team-a. Erin asked dave by name.
team-b's request stayed on the team. review_round counts each reviewer's rounds of
work on the PR (see review_rounds.py). Alice's review answers her own request and
team-b's, since any human review answers a team request that stayed on the team.
team-a's swapped request has no answer of its own, and bob and dave have not
reviewed.
"""
from enum import Enum
from functools import partial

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
    PULL_REQUESTS_ADDRESS,
    REVIEWS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import (
    NON_PERSON_REVIEWER_LOGINS,
    PRAuthorKind,
    author_kind_sql,
    is_known_pr_author_sql,
    sql_string_list,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    CRAWL_ID_COLUMN,
    PR_LATEST_CRAWL_VIEW_BUILDER,
    PR_NUMBER_COLUMN,
    REPOSITORY_FULL_NAME_COLUMN,
)
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    PR_STATE_INTERVALS_VIEW_BUILDER,
    PR_STATE_READY,
)
from recidiviz.monitoring.eng_metrics.review_rounds import (
    ACTOR_LOGIN_COLUMN,
    EVENT_AT_COLUMN,
    EVENT_KIND_COLUMN,
    OCCURRED_AT_COLUMN,
    REQUEST_INDEX_COLUMN,
    REQUESTED_REVIEWER_LOGIN_COLUMN,
    REQUESTED_TEAM_SLUG_COLUMN,
    REVIEW_ID_COLUMN,
    REVIEW_ROUND_COLUMN,
    REVIEWER_LOGIN_COLUMN,
    ROUND_KEY_COLUMN,
    ReviewRoundEventKind,
    build_numbered_review_requests_query,
    build_review_round_events_query,
)
from recidiviz.monitoring.eng_metrics.state_interval_hours import interval_hours_sql
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_REVIEW_REQUESTS_VIEW_ID = "pr_review_requests"

REQUESTED_LOGIN_COLUMN = "requested_login"
PR_AUTHOR_LOGIN_COLUMN = "pr_author_login"
PR_AUTHOR_KIND_COLUMN = "pr_author_kind"
REQUESTED_AT_COLUMN = "requested_at"
REQUEST_SOURCE_COLUMN = "request_source"
ASSIGNED_FROM_TEAM_SLUG_COLUMN = "assigned_from_team_slug"
AUTO_ASSIGNED_COLUMN = "auto_assigned"
REMOVED_AT_COLUMN = "removed_at"
ANSWERED_AT_COLUMN = "answered_at"
ANSWERED_BY_LOGIN_COLUMN = "answered_by_login"
ANSWERING_REVIEW_ID_COLUMN = "answering_review_id"
RESPONSE_HOURS_COLUMN = "response_hours"
RESPONSE_BUSINESS_HOURS_COLUMN = "response_business_hours"

# The CTE whose rows are answered requests, and the alias of their state
# intervals, that interval_hours_sql reads.
_ANSWERS_CTE = "answers"
_INTERVALS_ALIAS = "state_intervals"
# The time a review was submitted, in the answer_candidates CTE.
_SUBMITTED_AT_COLUMN = "submitted_at"

# Value of timeline_items.item_type for the removal of a review request.
REVIEW_REQUEST_REMOVED_EVENT_TYPE = "ReviewRequestRemovedEvent"

# GitHub removes a team's request within a few seconds when it auto-assigns members
# and drops the team. In the staging crawl, 2,854 of 2,874 team removals within 10
# seconds came within 2 seconds, and removals after 10 seconds spread out over
# minutes and days, as a person removing the team by hand would.
SWAP_REMOVAL_MAX_SECONDS = 10

# GitHub requests the picked members in the same second as the swap removal, or a
# second or two before or after it.
ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP = 5

# GitHub can stamp a routed person request up to a second before its team request.
# Earlier person requests come at the background rate of unrelated requests. In
# the staging crawl from September to December 2026, 30 person requests near a swap
# came 1 second before the team request, and 4 to 11 came at each second from 2 to
# 10 seconds before, as many as at each second from 6 to 15 seconds after.
ROUTED_REQUEST_MAX_SECONDS_BEFORE_TEAM_REQUEST = 1


class ReviewRequestSource(Enum):
    """How a reviewer was asked to review a PR.
    ROUTED: GitHub picked the person when it auto-assigned members of a team and
      removed the team's request.
    NAMED: any other request to a person, such as one the author made by hand.
    TEAM: a request to a team.
    UNREQUESTED: the reviewer had no request. Appears only in pr_reviews, never in
      pr_review_requests.
    """

    ROUTED = "routed"
    NAMED = "named"
    TEAM = "team"
    UNREQUESTED = "unrequested"


_VIEW_DESCRIPTION = f"""One row per review request in the measured repos, from
each PR's latest crawl, to a person or to a team. request_source says how the
reviewer was asked. A team request that GitHub removes within {SWAP_REMOVAL_MAX_SECONDS} seconds
is a swap: GitHub auto-assigned members of the team and dropped the team. Its row
has auto_assigned true, and person requests within {ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP} seconds of the removal,
either side, and no more than {ROUTED_REQUEST_MAX_SECONDS_BEFORE_TEAM_REQUEST} second before the team request, are routed
from that team. Every other person request is named.
removed_at is set when someone withdrew the request before the next request to the
same person or team. review_round counts each reviewer's rounds of work on the PR:
a request after the reviewer reviewed starts the next round, so filter to round 1
to leave out re-requests.

answered_at is the earliest review at or after the request, and no later than
removed_at, that answers it: the person's own review in the same round, or for a
team request that stayed on the team, a human review by anyone but the PR author.
A swapped team request has no answer, because its wait moved to the people.
response_hours counts only the time the PR was ready between the request and the
answer. A request with no answer has null answer and wait columns, whether it was
ignored, made moot by another reviewer, or still pending at crawl time.

Known limits. A team that a person tags by hand and that auto-assigns gives routed
requests. A person listed by name in CODEOWNERS gives named requests. A team
request that stays on the team, with person requests in the same second, gives
named requests, because the view cannot tell auto-assignment that keeps the team
from people picked on the form that creates the PR. The mix of routed and named
shifts as teams turn on auto-assignment, so a trend of named against routed
partly shows team settings, not how authors choose reviewers. Team membership is
unknown, so the review that answers a team request can come from someone outside
the team. A request with neither a login nor a team is labeled named and never
has an answer. Most of these, from 2024 to June 2026, look like requests to teams
that were later deleted, not to deleted people. Requests to GitHub's Copilot
review bot, from 2025 to July 2026, are labeled named, and its bot review answers
them, because the crawl does not store the account type of a requested reviewer.
"""


def _request_target_sql(alias: str) -> str:
    """Returns a SQL expression naming who a request or removal row in alias is
    for: "team:<slug>" or "user:<login>". It is null for a deleted account, so a
    deleted account's request never matches a removal.
    """
    return (
        f"COALESCE(CONCAT('team:', {alias}.{REQUESTED_TEAM_SLUG_COLUMN}), "
        f"CONCAT('user:', {alias}.{REQUESTED_REVIEWER_LOGIN_COLUMN}))"
    )


def _build_query_template() -> str:
    """Returns the view query template."""
    response_hours_sql = partial(
        interval_hours_sql,
        stage_cte=_ANSWERS_CTE,
        intervals_cte=_INTERVALS_ALIAS,
        states=[PR_STATE_READY],
        start_column=REQUESTED_AT_COLUMN,
        end_column=ANSWERED_AT_COLUMN,
    )
    query_template = f"""
WITH prs AS (
    SELECT
        pull_requests.repository_full_name,
        pull_requests.pr_number,
        pull_requests.crawl_id,
        pull_requests.author_login,
        pull_requests.author_type
    FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}`
    JOIN `{{project_id}}.{PULL_REQUESTS_ADDRESS.to_str()}` pull_requests
    USING (repository_full_name, pr_number, crawl_id)
),
numbered_requests AS (
{fix_indent(build_numbered_review_requests_query(), indent_level=4)}
),
round_events AS (
{fix_indent(build_review_round_events_query(), indent_level=4)}
),
request_rounds AS (
    SELECT
        repository_full_name,
        pr_number,
        {REQUEST_INDEX_COLUMN},
        {REVIEW_ROUND_COLUMN}
    FROM round_events
    WHERE {EVENT_KIND_COLUMN} = '{ReviewRoundEventKind.REQUEST.value}'
),
-- Each request with the time of the next request to the same person or team, which
-- ends the window in which a removal withdraws it.
requests_with_next AS (
    SELECT
        *,
        LEAD({OCCURRED_AT_COLUMN}) OVER (
            PARTITION BY repository_full_name, pr_number, {_request_target_sql("numbered_requests")}
            ORDER BY {REQUEST_INDEX_COLUMN}
        ) AS next_requested_at
    FROM numbered_requests
),
removals AS (
    SELECT
        timeline_items.repository_full_name,
        timeline_items.pr_number,
        timeline_items.occurred_at,
        timeline_items.requested_reviewer_login,
        timeline_items.requested_team_slug
    FROM prs
    JOIN `{{project_id}}.{TIMELINE_ITEMS_ADDRESS.to_str()}` timeline_items
    USING (repository_full_name, pr_number, crawl_id)
    WHERE timeline_items.item_type = '{REVIEW_REQUEST_REMOVED_EVENT_TYPE}'
),
-- One row per team request and removal of that team's request that came 0 to
-- {SWAP_REMOVAL_MAX_SECONDS} seconds after it. Such a removal is a swap removal.
swaps AS (
    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        requests.{REQUESTED_TEAM_SLUG_COLUMN},
        requests.{OCCURRED_AT_COLUMN} AS team_requested_at,
        removals.{OCCURRED_AT_COLUMN} AS removed_at
    FROM numbered_requests requests
    JOIN removals
    ON removals.repository_full_name = requests.repository_full_name
        AND removals.pr_number = requests.pr_number
        AND removals.{REQUESTED_TEAM_SLUG_COLUMN} = requests.{REQUESTED_TEAM_SLUG_COLUMN}
        AND removals.{OCCURRED_AT_COLUMN} BETWEEN requests.{OCCURRED_AT_COLUMN}
            AND TIMESTAMP_ADD(requests.{OCCURRED_AT_COLUMN}, INTERVAL {SWAP_REMOVAL_MAX_SECONDS} SECOND)
),
swap_removals AS (
    SELECT DISTINCT
        repository_full_name,
        pr_number,
        {REQUESTED_TEAM_SLUG_COLUMN},
        removed_at
    FROM swaps
),
swapped_requests AS (
    SELECT DISTINCT
        repository_full_name,
        pr_number,
        {REQUEST_INDEX_COLUMN}
    FROM swaps
),
-- A person request within {ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP} seconds of a swap removal, and no more than
-- {ROUTED_REQUEST_MAX_SECONDS_BEFORE_TEAM_REQUEST} second before the team request, is routed from that team.
-- A person request near the swap removals of two teams is routed from the team
-- whose removal is nearest the request. A tie goes to the team whose request has
-- the lower request_index, which is the earlier request and then the lower team
-- slug. A request with no login, or to a bot in NON_PERSON_REVIEWER_LOGINS, is
-- never routed.
routed_requests AS (
    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        swaps.{REQUESTED_TEAM_SLUG_COLUMN} AS {ASSIGNED_FROM_TEAM_SLUG_COLUMN}
    FROM numbered_requests requests
    JOIN swaps
    ON swaps.repository_full_name = requests.repository_full_name
        AND swaps.pr_number = requests.pr_number
        AND swaps.removed_at BETWEEN
            TIMESTAMP_SUB(requests.{OCCURRED_AT_COLUMN}, INTERVAL {ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP} SECOND)
            AND TIMESTAMP_ADD(requests.{OCCURRED_AT_COLUMN}, INTERVAL {ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP} SECOND)
        AND requests.{OCCURRED_AT_COLUMN} >= TIMESTAMP_SUB(swaps.team_requested_at, INTERVAL {ROUTED_REQUEST_MAX_SECONDS_BEFORE_TEAM_REQUEST} SECOND)
    WHERE requests.{REQUESTED_TEAM_SLUG_COLUMN} IS NULL
        AND requests.{REQUESTED_REVIEWER_LOGIN_COLUMN} IS NOT NULL
        AND requests.{REQUESTED_REVIEWER_LOGIN_COLUMN} NOT IN ({sql_string_list(NON_PERSON_REVIEWER_LOGINS)})
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY requests.repository_full_name, requests.pr_number, requests.{REQUEST_INDEX_COLUMN}
        ORDER BY
            ABS(TIMESTAMP_DIFF(swaps.removed_at, requests.{OCCURRED_AT_COLUMN}, SECOND)),
            swaps.{REQUEST_INDEX_COLUMN},
            swaps.removed_at
    ) = 1
),
non_swap_removals AS (
    SELECT
        removals.*
    FROM removals
    LEFT JOIN swap_removals
    ON swap_removals.repository_full_name = removals.repository_full_name
        AND swap_removals.pr_number = removals.pr_number
        AND swap_removals.{REQUESTED_TEAM_SLUG_COLUMN} = removals.{REQUESTED_TEAM_SLUG_COLUMN}
        AND swap_removals.removed_at = removals.{OCCURRED_AT_COLUMN}
    WHERE swap_removals.removed_at IS NULL
),
first_removals AS (
    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        MIN(non_swap_removals.{OCCURRED_AT_COLUMN}) AS {REMOVED_AT_COLUMN}
    FROM requests_with_next requests
    JOIN non_swap_removals
    ON non_swap_removals.repository_full_name = requests.repository_full_name
        AND non_swap_removals.pr_number = requests.pr_number
        AND {_request_target_sql("non_swap_removals")} = {_request_target_sql("requests")}
        AND non_swap_removals.{OCCURRED_AT_COLUMN} >= requests.{OCCURRED_AT_COLUMN}
        AND (
            requests.next_requested_at IS NULL
            OR non_swap_removals.{OCCURRED_AT_COLUMN} < requests.next_requested_at
        )
    GROUP BY requests.repository_full_name, requests.pr_number, requests.{REQUEST_INDEX_COLUMN}
),
human_reviews AS (
    SELECT
        reviews.repository_full_name,
        reviews.pr_number,
        reviews.review_id,
        reviews.author_login,
        reviews.submitted_at
    FROM prs
    JOIN `{{project_id}}.{REVIEWS_ADDRESS.to_str()}` reviews
    USING (repository_full_name, pr_number, crawl_id)
    -- A PENDING review has no submitted_at.
    WHERE reviews.submitted_at IS NOT NULL
        AND ({author_kind_sql("reviews.author_login", "reviews.author_type")}) = '{PRAuthorKind.HUMAN.value}'
        AND NOT {is_known_pr_author_sql(login="reviews.author_login", pr_author_login="prs.author_login")}
),
-- Each request with every review that can answer it: for a person request, the
-- person's reviews in the request's round, and for a team request that GitHub
-- did not swap, every human review not by the PR author.
answer_candidates AS (
    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        reviews.{REVIEW_ID_COLUMN},
        reviews.{REVIEWER_LOGIN_COLUMN},
        reviews.{EVENT_AT_COLUMN} AS {_SUBMITTED_AT_COLUMN}
    FROM round_events requests
    JOIN round_events reviews
    ON reviews.repository_full_name = requests.repository_full_name
        AND reviews.pr_number = requests.pr_number
        AND reviews.{ROUND_KEY_COLUMN} = requests.{ROUND_KEY_COLUMN}
        AND reviews.{REVIEW_ROUND_COLUMN} = requests.{REVIEW_ROUND_COLUMN}
        AND reviews.{EVENT_KIND_COLUMN} = '{ReviewRoundEventKind.REVIEW.value}'
    WHERE requests.{EVENT_KIND_COLUMN} = '{ReviewRoundEventKind.REQUEST.value}'

    UNION ALL

    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        human_reviews.review_id AS {REVIEW_ID_COLUMN},
        human_reviews.author_login AS {REVIEWER_LOGIN_COLUMN},
        human_reviews.submitted_at AS {_SUBMITTED_AT_COLUMN}
    FROM numbered_requests requests
    LEFT JOIN swapped_requests
    USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
    JOIN human_reviews
    USING (repository_full_name, pr_number)
    WHERE requests.{REQUESTED_TEAM_SLUG_COLUMN} IS NOT NULL
        AND swapped_requests.{REQUEST_INDEX_COLUMN} IS NULL
),
-- A request's answer is the earliest candidate review at or after the request,
-- unless the request was withdrawn before it.
{_ANSWERS_CTE} AS (
    SELECT
        requests.repository_full_name,
        requests.pr_number,
        requests.{REQUEST_INDEX_COLUMN},
        requests.{OCCURRED_AT_COLUMN} AS {REQUESTED_AT_COLUMN},
        answer_candidates.{_SUBMITTED_AT_COLUMN} AS {ANSWERED_AT_COLUMN},
        answer_candidates.{REVIEWER_LOGIN_COLUMN} AS {ANSWERED_BY_LOGIN_COLUMN},
        answer_candidates.{REVIEW_ID_COLUMN} AS {ANSWERING_REVIEW_ID_COLUMN}
    FROM numbered_requests requests
    JOIN answer_candidates
    USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
    LEFT JOIN first_removals
    USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
    WHERE answer_candidates.{_SUBMITTED_AT_COLUMN} >= requests.{OCCURRED_AT_COLUMN}
        AND (
            first_removals.{REMOVED_AT_COLUMN} IS NULL
            OR answer_candidates.{_SUBMITTED_AT_COLUMN} <= first_removals.{REMOVED_AT_COLUMN}
        )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY requests.repository_full_name, requests.pr_number, requests.{REQUEST_INDEX_COLUMN}
        ORDER BY answer_candidates.{_SUBMITTED_AT_COLUMN}, answer_candidates.{REVIEW_ID_COLUMN}
    ) = 1
),
-- The requested_at and answered_at of each request have one value, so grouping
-- by them keeps one row per request.
response_times AS (
    SELECT
        repository_full_name,
        pr_number,
        {REQUEST_INDEX_COLUMN},
{fix_indent(response_hours_sql(business=False), indent_level=8)} AS {RESPONSE_HOURS_COLUMN},
{fix_indent(response_hours_sql(business=True), indent_level=8)} AS {RESPONSE_BUSINESS_HOURS_COLUMN}
    FROM {_ANSWERS_CTE}
    LEFT JOIN `{{project_id}}.{PR_STATE_INTERVALS_VIEW_BUILDER.table_for_query.to_str()}` {_INTERVALS_ALIAS}
    USING (repository_full_name, pr_number)
    GROUP BY
        repository_full_name,
        pr_number,
        {REQUEST_INDEX_COLUMN},
        {_ANSWERS_CTE}.{REQUESTED_AT_COLUMN},
        {_ANSWERS_CTE}.{ANSWERED_AT_COLUMN}
)
SELECT
    requests.{REPOSITORY_FULL_NAME_COLUMN},
    requests.{PR_NUMBER_COLUMN},
    requests.{CRAWL_ID_COLUMN},
    requests.{REQUEST_INDEX_COLUMN},
    requests.{REQUESTED_REVIEWER_LOGIN_COLUMN} AS {REQUESTED_LOGIN_COLUMN},
    requests.{REQUESTED_TEAM_SLUG_COLUMN} AS {REQUESTED_TEAM_SLUG_COLUMN},
    requests.{ACTOR_LOGIN_COLUMN} AS {ACTOR_LOGIN_COLUMN},
    prs.author_login AS {PR_AUTHOR_LOGIN_COLUMN},
{fix_indent(author_kind_sql("prs.author_login", "prs.author_type"), indent_level=4)} AS {PR_AUTHOR_KIND_COLUMN},
    requests.{OCCURRED_AT_COLUMN} AS {REQUESTED_AT_COLUMN},
    CASE
        WHEN requests.{REQUESTED_TEAM_SLUG_COLUMN} IS NOT NULL THEN '{ReviewRequestSource.TEAM.value}'
        WHEN routed_requests.{REQUEST_INDEX_COLUMN} IS NOT NULL THEN '{ReviewRequestSource.ROUTED.value}'
        ELSE '{ReviewRequestSource.NAMED.value}'
    END AS {REQUEST_SOURCE_COLUMN},
    routed_requests.{ASSIGNED_FROM_TEAM_SLUG_COLUMN},
    IF(
        requests.{REQUESTED_TEAM_SLUG_COLUMN} IS NULL,
        NULL,
        swapped_requests.{REQUEST_INDEX_COLUMN} IS NOT NULL
    ) AS {AUTO_ASSIGNED_COLUMN},
    request_rounds.{REVIEW_ROUND_COLUMN},
    first_removals.{REMOVED_AT_COLUMN},
    {_ANSWERS_CTE}.{ANSWERED_AT_COLUMN},
    {_ANSWERS_CTE}.{ANSWERED_BY_LOGIN_COLUMN},
    {_ANSWERS_CTE}.{ANSWERING_REVIEW_ID_COLUMN},
    response_times.{RESPONSE_HOURS_COLUMN},
    response_times.{RESPONSE_BUSINESS_HOURS_COLUMN}
FROM numbered_requests requests
JOIN prs
USING (repository_full_name, pr_number, crawl_id)
LEFT JOIN request_rounds
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
LEFT JOIN routed_requests
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
LEFT JOIN swapped_requests
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
LEFT JOIN first_removals
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
LEFT JOIN {_ANSWERS_CTE}
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
LEFT JOIN response_times
USING (repository_full_name, pr_number, {REQUEST_INDEX_COLUMN})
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
        String(
            name=CRAWL_ID_COLUMN,
            description="UUID of the latest crawl of the PR, which every row read by this view has.",
            mode="REQUIRED",
        ),
        Integer(
            name=REQUEST_INDEX_COLUMN,
            description=(
                "The order of the request on the PR, from 1, by requested_at, then "
                "requested_team_slug and then requested_login, nulls first. With "
                "repository_full_name and pr_number, it identifies the row."
            ),
            mode="REQUIRED",
        ),
        String(
            name=REQUESTED_LOGIN_COLUMN,
            description=(
                "GitHub login of the requested person. Null for a team request, "
                "and for a person whose account was deleted."
            ),
            mode="NULLABLE",
        ),
        String(
            name=REQUESTED_TEAM_SLUG_COLUMN,
            description="Slug of the requested team. Null for a person request.",
            mode="NULLABLE",
        ),
        String(
            name=ACTOR_LOGIN_COLUMN,
            description=(
                "GitHub login of the account that made the request. GitHub names "
                "the PR author even for requests it makes itself, so this cannot "
                "tell a routed request from a named one."
            ),
            mode="NULLABLE",
        ),
        String(
            name=PR_AUTHOR_LOGIN_COLUMN,
            description="GitHub login of the PR author. Null for a deleted account.",
            mode="NULLABLE",
        ),
        String(
            name=PR_AUTHOR_KIND_COLUMN,
            description="human, agent or automation. See author_kind_sql in exclusions.py.",
            mode="REQUIRED",
        ),
        Timestamp(
            name=REQUESTED_AT_COLUMN,
            description="When the request was made.",
            mode="NULLABLE",
        ),
        String(
            name=REQUEST_SOURCE_COLUMN,
            description=(
                f"{ReviewRequestSource.TEAM.value} for a team request. "
                f"{ReviewRequestSource.ROUTED.value} for a person request within "
                f"{ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP} seconds, either side, of "
                "GitHub removing a team request it swapped for members of the team, "
                f"and no more than {ROUTED_REQUEST_MAX_SECONDS_BEFORE_TEAM_REQUEST} "
                "second before the team request. "
                f"{ReviewRequestSource.NAMED.value} for any other person request."
            ),
            mode="REQUIRED",
        ),
        String(
            name=ASSIGNED_FROM_TEAM_SLUG_COLUMN,
            description=(
                "For a routed request, the team GitHub picked the person from. When "
                "the swap removals of two teams are near the request, the team whose "
                "removal is nearest, then the team whose request has the lower "
                "request_index. Null otherwise."
            ),
            mode="NULLABLE",
        ),
        Bool(
            name=AUTO_ASSIGNED_COLUMN,
            description=(
                "For a team request, true when GitHub removed it within "
                f"{SWAP_REMOVAL_MAX_SECONDS} seconds because it auto-assigned team "
                "members instead, and false when it stayed on the team. Null for a "
                "person request."
            ),
            mode="NULLABLE",
        ),
        Integer(
            name=REVIEW_ROUND_COLUMN,
            description=(
                "For a person request, the requested reviewer's round of work on the "
                "PR. Round 1 starts with the reviewer's first request or review. A "
                "request after they reviewed in the current round starts the next "
                "round, and a second request before any review stays in the same "
                "round. Rounds of 2 or more are re-requests. A deleted account's "
                "request is always round 1. Null for a team request."
            ),
            mode="NULLABLE",
        ),
        Timestamp(
            name=REMOVED_AT_COLUMN,
            description=(
                "When the request was withdrawn: the first removal of a request to "
                "the same person or team at or after requested_at and before the "
                "next request to them, leaving out GitHub's removal of a swapped "
                "team request. GitHub records no removal when a person submits a "
                "review. Null when there is none."
            ),
            mode="NULLABLE",
        ),
        Timestamp(
            name=ANSWERED_AT_COLUMN,
            description=(
                "When the request was answered: submitted_at of the earliest review "
                "at or after requested_at, and no later than removed_at, that can "
                "answer it. For a person request, that is the person's review in "
                "the same review round. For a team request that GitHub did not "
                "swap, it is a human review by anyone but the PR author, who may "
                "not be on the team. Null for a swapped team request, for a request "
                "with neither a login nor a team, and for a request with no such "
                "review, such as one still pending when the PR was crawled."
            ),
            mode="NULLABLE",
        ),
        String(
            name=ANSWERED_BY_LOGIN_COLUMN,
            description="GitHub login of the author of the answering review.",
            mode="NULLABLE",
        ),
        String(
            name=ANSWERING_REVIEW_ID_COLUMN,
            description="review_id of the answering review.",
            mode="NULLABLE",
        ),
        Float(
            name=RESPONSE_HOURS_COLUMN,
            description=(
                "Hours from requested_at to answered_at while the PR was ready, "
                "leaving out time in draft or closed (see pr_state_intervals). "
                "Null when the request has no answer."
            ),
            mode="NULLABLE",
        ),
        Float(
            name=RESPONSE_BUSINESS_HOURS_COLUMN,
            description=(
                "response_hours, leaving out the weekend window as well (see "
                "business_hours.py)."
            ),
            mode="NULLABLE",
        ),
    ]


PR_REVIEW_REQUESTS_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_REVIEW_REQUESTS_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=[REPOSITORY_FULL_NAME_COLUMN],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_REVIEW_REQUESTS_VIEW_BUILDER.build_and_print()
