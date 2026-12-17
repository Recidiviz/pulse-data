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
"""One row per pull request with how many people reviewed it and how many people
and teams were asked to.

For example, if a PR by erin has these pr_review_requests rows (columns
abridged):

    request_index  requested_login  requested_team_slug
    1              NULL             team-a
    2              alice            NULL
    3              bob              NULL
    4              alice            NULL

...and these pr_reviews rows, where claude is an agent and dependabot is
automation:

    review_id  reviewer_login  reviewer_kind
    r1         alice           human
    r2         alice           human
    r3         claude          agent
    r4         dependabot      automation

...this view returns (columns abridged):

    human_reviewer_count  agent_reviewer_count  requested_person_count  requested_team_count
    1                     1                     2                       1

Alice reviewed twice and was asked twice, and counts once as a reviewer and once
as a requested person. Dependabot counts as neither a human nor an agent
reviewer. A review or a request by a deleted account has no login, so each one
counts as its own person.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Integer,
    String,
)
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import (
    NON_PERSON_REVIEWER_LOGINS,
    PRAuthorKind,
    sql_string_list,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
    PR_NUMBER_COLUMN,
    REPOSITORY_FULL_NAME_COLUMN,
)
from recidiviz.monitoring.eng_metrics.pr_review_requests import (
    ANSWERED_AT_COLUMN,
    PR_REVIEW_REQUESTS_VIEW_BUILDER,
    REMOVED_AT_COLUMN,
    REQUESTED_LOGIN_COLUMN,
    REQUESTED_TEAM_SLUG_COLUMN,
)
from recidiviz.monitoring.eng_metrics.pr_reviews import (
    PR_REVIEWS_VIEW_BUILDER,
    REVIEW_ID_COLUMN,
    REVIEWER_KIND_COLUMN,
)
from recidiviz.monitoring.eng_metrics.review_rounds import (
    REQUEST_INDEX_COLUMN,
    REVIEWER_LOGIN_COLUMN,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_REVIEWER_COUNTS_VIEW_ID = "pr_reviewer_counts"

HUMAN_REVIEWER_COUNT_COLUMN = "human_reviewer_count"
AGENT_REVIEWER_COUNT_COLUMN = "agent_reviewer_count"
REQUESTED_PERSON_COUNT_COLUMN = "requested_person_count"
REQUESTED_TEAM_COUNT_COLUMN = "requested_team_count"

_VIEW_DESCRIPTION = """One row per pull request in the measured repos, with the
number of distinct people who reviewed it and of people and teams asked to
review it. The reviewer counts read pr_reviews and the request counts read
pr_review_requests, so the rules of those views apply.
"""


def _build_query_template() -> str:
    """Returns the view query template."""
    query_template = f"""
WITH reviewer_counts AS (
    SELECT
        {REPOSITORY_FULL_NAME_COLUMN},
        {PR_NUMBER_COLUMN},
        COUNT(DISTINCT IF(
            {REVIEWER_KIND_COLUMN} = '{PRAuthorKind.HUMAN.value}',
            COALESCE({REVIEWER_LOGIN_COLUMN}, CONCAT('review:', {REVIEW_ID_COLUMN})),
            NULL
        )) AS {HUMAN_REVIEWER_COUNT_COLUMN},
        COUNT(DISTINCT IF(
            {REVIEWER_KIND_COLUMN} = '{PRAuthorKind.AGENT.value}',
            COALESCE({REVIEWER_LOGIN_COLUMN}, CONCAT('review:', {REVIEW_ID_COLUMN})),
            NULL
        )) AS {AGENT_REVIEWER_COUNT_COLUMN}
    FROM `{{project_id}}.{PR_REVIEWS_VIEW_BUILDER.table_for_query.to_str()}`
    GROUP BY {REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN}
),
-- A request with no team is for a person, unless it is to a bot in
-- NON_PERSON_REVIEWER_LOGINS. A deleted account has no login, so its request
-- counts as its own person. A request removed by hand before it was answered is
-- left out. GitHub's swap removals never set removed_at.
request_counts AS (
    SELECT
        {REPOSITORY_FULL_NAME_COLUMN},
        {PR_NUMBER_COLUMN},
        COUNT(DISTINCT IF(
            {REQUESTED_TEAM_SLUG_COLUMN} IS NULL
                AND IFNULL({REQUESTED_LOGIN_COLUMN}, '') NOT IN ({sql_string_list(NON_PERSON_REVIEWER_LOGINS)}),
            COALESCE(
                {REQUESTED_LOGIN_COLUMN},
                CONCAT('request:', CAST({REQUEST_INDEX_COLUMN} AS STRING))
            ),
            NULL
        )) AS {REQUESTED_PERSON_COUNT_COLUMN},
        COUNT(DISTINCT {REQUESTED_TEAM_SLUG_COLUMN}) AS {REQUESTED_TEAM_COUNT_COLUMN}
    FROM `{{project_id}}.{PR_REVIEW_REQUESTS_VIEW_BUILDER.table_for_query.to_str()}`
    WHERE {REMOVED_AT_COLUMN} IS NULL OR {ANSWERED_AT_COLUMN} IS NOT NULL
    GROUP BY {REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN}
)
SELECT
    prs.{REPOSITORY_FULL_NAME_COLUMN},
    prs.{PR_NUMBER_COLUMN},
    IFNULL(reviewer_counts.{HUMAN_REVIEWER_COUNT_COLUMN}, 0) AS {HUMAN_REVIEWER_COUNT_COLUMN},
    IFNULL(reviewer_counts.{AGENT_REVIEWER_COUNT_COLUMN}, 0) AS {AGENT_REVIEWER_COUNT_COLUMN},
    IFNULL(request_counts.{REQUESTED_PERSON_COUNT_COLUMN}, 0) AS {REQUESTED_PERSON_COUNT_COLUMN},
    IFNULL(request_counts.{REQUESTED_TEAM_COUNT_COLUMN}, 0) AS {REQUESTED_TEAM_COUNT_COLUMN}
FROM `{{project_id}}.{PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query.to_str()}` prs
LEFT JOIN reviewer_counts
USING ({REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN})
LEFT JOIN request_counts
USING ({REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN})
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
            name=HUMAN_REVIEWER_COUNT_COLUMN,
            description=(
                "Distinct human reviewers with a submitted review. Each review by "
                "a deleted account counts once."
            ),
            mode="REQUIRED",
        ),
        Integer(
            name=AGENT_REVIEWER_COUNT_COLUMN,
            description=(
                "Distinct agent reviewers, such as claude or Copilot code review, "
                "with a submitted review."
            ),
            mode="REQUIRED",
        ),
        Integer(
            name=REQUESTED_PERSON_COUNT_COLUMN,
            description=(
                "Distinct people asked for review, by name or routed from a team. "
                "Requests to the Copilot review bot, and requests removed by hand "
                "before they were answered, are left out. Each request to a "
                "deleted account counts once."
            ),
            mode="REQUIRED",
        ),
        Integer(
            name=REQUESTED_TEAM_COUNT_COLUMN,
            description=(
                "Distinct teams asked for review. A team request removed by hand "
                "before it was answered is left out, and one that GitHub swapped "
                "for members of the team still counts."
            ),
            mode="REQUIRED",
        ),
    ]


PR_REVIEWER_COUNTS_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_REVIEWER_COUNTS_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=[REPOSITORY_FULL_NAME_COLUMN],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_REVIEWER_COUNTS_VIEW_BUILDER.build_and_print()
