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
how the reviewer was asked and the request's review round.

For example, if a PR by erin has these timeline_items rows in its latest crawl
(columns abridged):

    item_type                  occurred_at  requested_reviewer_login  requested_team_slug
    ReviewRequestedEvent       10:00:00     NULL                      team-a
    ReviewRequestRemovedEvent  10:00:01     NULL                      team-a
    ReviewRequestedEvent       10:00:01     alice                     NULL
    ReviewRequestedEvent       10:00:01     bob                       NULL
    ReviewRequestedEvent       10:05:00     dave                      NULL
    ReviewRequestedEvent       10:05:00     NULL                      team-b

...this view returns (columns abridged):

    request_index  requested_login  requested_team_slug  request_source  assigned_from_team_slug  auto_assigned  review_round
    1              NULL             team-a               team            NULL                     true           NULL
    2              alice            NULL                 routed          team-a                   NULL           1
    3              bob              NULL                 routed          team-a                   NULL           1
    4              dave             NULL                 named           NULL                     NULL           1
    5              NULL             team-b               team            NULL                     false          NULL

GitHub removed team-a's request a second after it was made, so it swapped the team
for alice and bob, and they are routed from team-a. Erin asked dave by name.
team-b's request stayed on the team. review_round counts each reviewer's rounds of
work on the PR (see review_rounds.py).
"""
from enum import Enum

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
from recidiviz.monitoring.eng_metrics.exclusions import (
    NON_PERSON_REVIEWER_LOGINS,
    author_kind_sql,
    sql_string_list,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    CRAWL_ID_COLUMN,
    PR_LATEST_CRAWL_VIEW_BUILDER,
    PR_NUMBER_COLUMN,
    REPOSITORY_FULL_NAME_COLUMN,
)
from recidiviz.monitoring.eng_metrics.review_rounds import (
    ACTOR_LOGIN_COLUMN,
    EVENT_KIND_COLUMN,
    OCCURRED_AT_COLUMN,
    REQUEST_INDEX_COLUMN,
    REQUESTED_REVIEWER_LOGIN_COLUMN,
    REQUESTED_TEAM_SLUG_COLUMN,
    REVIEW_ROUND_COLUMN,
    ReviewRoundEventKind,
    build_numbered_review_requests_query,
    build_review_round_events_query,
)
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

Known limits. A team that a person tags by hand and that auto-assigns gives routed
requests. A person listed by name in CODEOWNERS gives named requests. A team
request that stays on the team, with person requests in the same second, gives
named requests, because the view cannot tell auto-assignment that keeps the team
from people picked on the form that creates the PR. The mix of routed and named
shifts as teams turn on auto-assignment, so a trend of named against routed
partly shows team settings, not how authors choose reviewers. A request with
neither a login nor a team is labeled named. Most of these, from 2024 to June 2026,
look like requests to teams that were later deleted, not to deleted people.
Requests to GitHub's Copilot review bot, from 2025 to July 2026, are labeled
named, because the crawl does not store the account type of a requested
reviewer.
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
request_rounds AS (
    SELECT
        repository_full_name,
        pr_number,
        {REQUEST_INDEX_COLUMN},
        {REVIEW_ROUND_COLUMN}
    FROM (
{fix_indent(build_review_round_events_query(), indent_level=8)}
    )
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
    first_removals.{REMOVED_AT_COLUMN}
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
