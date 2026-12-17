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
"""Query builders that number the review requests on each pull request and split
each reviewer's work on a PR into review rounds, for the review views.

For example, if a PR has these ReviewRequestedEvent rows in its latest crawl:

    occurred_at  requested_reviewer_login  requested_team_slug
    Mon 10:00    NULL                      team-b
    Mon 10:00    alice                     NULL
    Tue 09:00    bob                       NULL

...build_numbered_review_requests_query returns (columns abridged):

    occurred_at  requested_reviewer_login  requested_team_slug  request_index
    Mon 10:00    alice                     NULL                 1
    Mon 10:00    NULL                      team-b               2
    Tue 09:00    bob                       NULL                 3

Requests in the same second are numbered person requests first, then by team
slug and login.

A round is one reviewer's run of work on a PR. Round 1 starts with their first
person request or first review, whichever comes first. A person request to them
after they reviewed in the current round starts the next round. A second request
before any review, or a review with no new request, stays in the same round.

For example, if a PR by erin has these person requests and submitted reviews:

    event_kind  event_at   login
    request     Mon 10:00  alice
    review      Mon 12:00  alice
    review      Tue 09:00  alice
    request     Tue 10:00  bob
    request     Wed 10:00  alice
    request     Wed 11:00  alice
    review      Wed 15:00  alice

...build_review_round_events_query returns (columns abridged):

    reviewer_login  event_kind  event_at   request_index  review_round
    alice           request     Mon 10:00  1              1
    alice           review      Mon 12:00  NULL           1
    alice           review      Tue 09:00  NULL           1
    alice           request     Wed 10:00  3              2
    alice           request     Wed 11:00  4              2
    alice           review      Wed 15:00  NULL           2
    bob             request     Tue 10:00  2              1

Alice's follow-up review on Tuesday stays in round 1, the request on Wednesday
starts round 2, and the second request on Wednesday is a nudge in that round. Bob's
rounds are counted apart from Alice's.
"""
from enum import Enum

from recidiviz.github.metrics.tables import (
    PULL_REQUESTS_ADDRESS,
    REVIEWS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.exclusions import is_known_pr_author_sql
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.utils.string_formatting import fix_indent

# Value of timeline_items.item_type for a review request.
REVIEW_REQUESTED_EVENT_TYPE = "ReviewRequestedEvent"

REQUEST_INDEX_COLUMN = "request_index"
# Columns that build_numbered_review_requests_query keeps from timeline_items.
OCCURRED_AT_COLUMN = "occurred_at"
ACTOR_LOGIN_COLUMN = "actor_login"
REQUESTED_REVIEWER_LOGIN_COLUMN = "requested_reviewer_login"
REQUESTED_TEAM_SLUG_COLUMN = "requested_team_slug"

REVIEW_ROUND_COLUMN = "review_round"
REVIEWER_LOGIN_COLUMN = "reviewer_login"
# The key that review rounds are counted within on a PR: the reviewer's login, or,
# for a deleted account, a key of the review or request alone.
ROUND_KEY_COLUMN = "round_key"
EVENT_KIND_COLUMN = "event_kind"
EVENT_AT_COLUMN = "event_at"
REVIEW_ID_COLUMN = "review_id"
_KIND_RANK_COLUMN = "kind_rank"


class ReviewRoundEventKind(Enum):
    """The kind of event in a reviewer's work on a PR, in the event_kind column of
    build_review_round_events_query.
    REQUEST: a review request to the person.
    REVIEW: a review the person submitted.
    """

    REQUEST = "request"
    REVIEW = "review"


def build_numbered_review_requests_query() -> str:
    """Returns a query template, with a {project_id} placeholder, that has one row
    per ReviewRequestedEvent in each PR's latest crawl. Each row keeps the
    timeline_items columns repository_full_name, pr_number, crawl_id, occurred_at,
    actor_login, requested_reviewer_login and requested_team_slug, and adds
    request_index. request_index counts from 1 on each PR, in order of
    occurred_at, then requested_team_slug and then requested_reviewer_login, nulls
    first. actor_login breaks a tie between two requests to deleted accounts in
    the same second. A request to a person has a null requested_team_slug.
    """
    query_template = f"""
SELECT
    timeline_items.repository_full_name,
    timeline_items.pr_number,
    timeline_items.crawl_id,
    timeline_items.{OCCURRED_AT_COLUMN},
    timeline_items.{ACTOR_LOGIN_COLUMN},
    timeline_items.{REQUESTED_REVIEWER_LOGIN_COLUMN},
    timeline_items.{REQUESTED_TEAM_SLUG_COLUMN},
    ROW_NUMBER() OVER (
        PARTITION BY timeline_items.repository_full_name, timeline_items.pr_number
        ORDER BY
            timeline_items.{OCCURRED_AT_COLUMN},
            timeline_items.{REQUESTED_TEAM_SLUG_COLUMN} NULLS FIRST,
            timeline_items.{REQUESTED_REVIEWER_LOGIN_COLUMN} NULLS FIRST,
            timeline_items.{ACTOR_LOGIN_COLUMN}
    ) AS {REQUEST_INDEX_COLUMN}
FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}`
JOIN `{{project_id}}.{TIMELINE_ITEMS_ADDRESS.to_str()}` timeline_items
USING (repository_full_name, pr_number, crawl_id)
WHERE timeline_items.item_type = '{REVIEW_REQUESTED_EVENT_TYPE}'
"""
    return fix_indent(query_template, indent_level=0)


def build_review_round_events_query() -> str:
    """Returns a query template, with a {project_id} placeholder, that has one row
    per person request and one row per submitted review in each PR's latest crawl,
    with the review round of each.

    Reviews by the PR author and PENDING reviews are left out. The columns are
    repository_full_name, pr_number, reviewer_login, round_key, event_kind
    ("request" or "review"), event_at, request_index (null on a review, and the
    same number build_numbered_review_requests_query gives), review_id (null on a
    request) and review_round. round_key is the reviewer's login, or
    "review:<review_id>" for a review by a deleted account and
    "request:<request_index>" for a request to one, so each of those is its own
    round 1.
    """
    stream_order = f"""
PARTITION BY repository_full_name, pr_number, {ROUND_KEY_COLUMN}
ORDER BY {EVENT_AT_COLUMN}, {_KIND_RANK_COLUMN}, {REQUEST_INDEX_COLUMN}, {REVIEW_ID_COLUMN}
"""
    query_template = f"""
WITH numbered_requests AS (
{fix_indent(build_numbered_review_requests_query(), indent_level=4)}
),
-- kind_rank sorts a request before a review in the same second, so a review in
-- the same second as a request answers it and stays in its round.
events AS (
    SELECT
        repository_full_name,
        pr_number,
        {REQUESTED_REVIEWER_LOGIN_COLUMN} AS {REVIEWER_LOGIN_COLUMN},
        IFNULL(
            {REQUESTED_REVIEWER_LOGIN_COLUMN},
            CONCAT('request:', CAST({REQUEST_INDEX_COLUMN} AS STRING))
        ) AS {ROUND_KEY_COLUMN},
        '{ReviewRoundEventKind.REQUEST.value}' AS {EVENT_KIND_COLUMN},
        0 AS {_KIND_RANK_COLUMN},
        {OCCURRED_AT_COLUMN} AS {EVENT_AT_COLUMN},
        {REQUEST_INDEX_COLUMN},
        CAST(NULL AS STRING) AS {REVIEW_ID_COLUMN}
    FROM numbered_requests
    WHERE {REQUESTED_TEAM_SLUG_COLUMN} IS NULL

    UNION ALL

    SELECT
        reviews.repository_full_name,
        reviews.pr_number,
        reviews.author_login AS {REVIEWER_LOGIN_COLUMN},
        IFNULL(reviews.author_login, CONCAT('review:', reviews.review_id)) AS {ROUND_KEY_COLUMN},
        '{ReviewRoundEventKind.REVIEW.value}' AS {EVENT_KIND_COLUMN},
        1 AS {_KIND_RANK_COLUMN},
        reviews.submitted_at AS {EVENT_AT_COLUMN},
        CAST(NULL AS INT64) AS {REQUEST_INDEX_COLUMN},
        reviews.review_id AS {REVIEW_ID_COLUMN}
    FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}`
    JOIN `{{project_id}}.{PULL_REQUESTS_ADDRESS.to_str()}` pull_requests
    USING (repository_full_name, pr_number, crawl_id)
    JOIN `{{project_id}}.{REVIEWS_ADDRESS.to_str()}` reviews
    USING (repository_full_name, pr_number, crawl_id)
    -- A PENDING review has no submitted_at.
    WHERE reviews.submitted_at IS NOT NULL
        AND NOT {is_known_pr_author_sql(login="reviews.author_login", pr_author_login="pull_requests.author_login")}
),
-- A request starts a new round when the event just before it in the reviewer's
-- stream is a review.
round_boundaries AS (
    SELECT
        *,
        IFNULL(
            {EVENT_KIND_COLUMN} = '{ReviewRoundEventKind.REQUEST.value}'
                AND LAG({EVENT_KIND_COLUMN}) OVER (
{fix_indent(stream_order, indent_level=20)}
                ) = '{ReviewRoundEventKind.REVIEW.value}',
            FALSE
        ) AS is_round_boundary
    FROM events
)
SELECT
    repository_full_name,
    pr_number,
    {REVIEWER_LOGIN_COLUMN},
    {ROUND_KEY_COLUMN},
    {EVENT_KIND_COLUMN},
    {EVENT_AT_COLUMN},
    {REQUEST_INDEX_COLUMN},
    {REVIEW_ID_COLUMN},
    1 + COUNTIF(is_round_boundary) OVER (
{fix_indent(stream_order, indent_level=8)}
        ROWS UNBOUNDED PRECEDING
    ) AS {REVIEW_ROUND_COLUMN}
FROM round_boundaries
"""
    return fix_indent(query_template, indent_level=0)
