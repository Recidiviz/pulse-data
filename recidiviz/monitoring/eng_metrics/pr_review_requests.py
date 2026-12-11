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
"""One row per review request on a pull request, to a person or to a team.

For example, if a PR by erin has these ReviewRequestedEvent rows in its latest
crawl (columns abridged):

    occurred_at  requested_reviewer_login  requested_team_slug
    10:00:00     NULL                      team-a
    10:00:01     bob                       NULL
    10:00:01     alice                     NULL
    10:05:00     NULL                      team-b
    10:05:00     dave                      NULL

...this view returns (columns abridged):

    request_index  requested_login  requested_team_slug  requested_at
    1              NULL             team-a               10:00:00
    2              alice            NULL                 10:00:01
    3              bob              NULL                 10:00:01
    4              dave             NULL                 10:05:00
    5              NULL             team-b               10:05:00

Requests in the same second are numbered person requests first, then by team slug
and login.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import PULL_REQUESTS_ADDRESS
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import author_kind_sql
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    CRAWL_ID_COLUMN,
    PR_LATEST_CRAWL_VIEW_BUILDER,
    PR_NUMBER_COLUMN,
    REPOSITORY_FULL_NAME_COLUMN,
)
from recidiviz.monitoring.eng_metrics.review_rounds import (
    ACTOR_LOGIN_COLUMN,
    OCCURRED_AT_COLUMN,
    REQUEST_INDEX_COLUMN,
    REQUESTED_REVIEWER_LOGIN_COLUMN,
    REQUESTED_TEAM_SLUG_COLUMN,
    build_numbered_review_requests_query,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_REVIEW_REQUESTS_VIEW_ID = "pr_review_requests"

REQUESTED_LOGIN_COLUMN = "requested_login"
PR_AUTHOR_LOGIN_COLUMN = "pr_author_login"
PR_AUTHOR_KIND_COLUMN = "pr_author_kind"
REQUESTED_AT_COLUMN = "requested_at"

_VIEW_DESCRIPTION = """One row per review request in the measured repos, from
each PR's latest crawl, to a person or to a team. request_index numbers the
requests on each PR in time order.

A request with neither a login nor a team has both requested_login and
requested_team_slug null. Most of these, from 2024 to June 2026, look like
requests to teams that were later deleted, not to deleted people.
"""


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
    requests.{OCCURRED_AT_COLUMN} AS {REQUESTED_AT_COLUMN}
FROM numbered_requests requests
JOIN prs
USING (repository_full_name, pr_number, crawl_id)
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
                "the PR author even for requests it makes itself."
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
