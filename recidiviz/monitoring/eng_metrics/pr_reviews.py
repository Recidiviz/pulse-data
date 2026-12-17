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
"""One row per submitted review on a pull request, with the review round it
belongs to.

For example, if a PR by erin has these submitted reviews, and erin requested
alice at Mon 10:00 and again at Wed 12:00:

    review_id  reviewer_login  submitted_at
    r1         alice           Mon 11:00
    r2         carol           Mon 13:00
    r3         alice           Tue 09:00
    r4         alice           Wed 15:00
    r5         dave            Wed 16:00

...this view returns (columns abridged):

    review_id  reviewer_login  review_round
    r1         alice           1
    r2         carol           1
    r3         alice           1
    r4         alice           2
    r5         dave            1

Alice's follow-up on Tuesday has no request of its own, so it stays in her round
1, and erin's request on Wednesday starts her round 2. Each reviewer has rounds of
their own, so carol and dave are each in round 1.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import PULL_REQUESTS_ADDRESS, REVIEWS_ADDRESS
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import (
    author_kind_sql,
    reviewer_kind_sql,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    CRAWL_ID_COLUMN,
    PR_LATEST_CRAWL_VIEW_BUILDER,
    PR_NUMBER_COLUMN,
    REPOSITORY_FULL_NAME_COLUMN,
)
from recidiviz.monitoring.eng_metrics.pr_review_requests import (
    PR_AUTHOR_KIND_COLUMN,
    PR_AUTHOR_LOGIN_COLUMN,
)
from recidiviz.monitoring.eng_metrics.review_rounds import (
    EVENT_KIND_COLUMN,
    REVIEW_ID_COLUMN,
    REVIEW_ROUND_COLUMN,
    REVIEWER_LOGIN_COLUMN,
    ReviewRoundEventKind,
    build_review_round_events_query,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_REVIEWS_VIEW_ID = "pr_reviews"

REVIEWER_TYPE_COLUMN = "reviewer_type"
REVIEWER_KIND_COLUMN = "reviewer_kind"
STATE_COLUMN = "state"
SUBMITTED_AT_COLUMN = "submitted_at"
COMMENT_COUNT_COLUMN = "comment_count"
BODY_LENGTH_COLUMN = "body_length"

_VIEW_DESCRIPTION = """One row per submitted review in the measured repos, from
each PR's latest crawl, with the reviewer's review round. PENDING reviews and
reviews by the PR author, which are replies in threads on their own PR, are left
out. Bot and agent reviews stay, labeled by reviewer_kind.

review_round counts each reviewer's rounds of work on the PR, as in
pr_review_requests: a request after the reviewer reviewed starts the next round,
and a review with no new request stays in the current round. Filter to round 1
to leave out re-reviews.

Known limits. On a PR that an agent opened, the person who ran the agent can
review and approve it, and nothing in the crawl marks that person, so such a
review counts like any other. Use pr_author_kind to show reviews on agent PRs
apart.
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
round_events AS (
{fix_indent(build_review_round_events_query(), indent_level=4)}
),
review_events AS (
    SELECT
        repository_full_name,
        pr_number,
        {REVIEW_ROUND_COLUMN},
        {REVIEW_ID_COLUMN}
    FROM round_events
    WHERE {EVENT_KIND_COLUMN} = '{ReviewRoundEventKind.REVIEW.value}'
)
SELECT
    prs.{REPOSITORY_FULL_NAME_COLUMN},
    prs.{PR_NUMBER_COLUMN},
    prs.{CRAWL_ID_COLUMN},
    reviews.review_id AS {REVIEW_ID_COLUMN},
    reviews.author_login AS {REVIEWER_LOGIN_COLUMN},
    reviews.author_type AS {REVIEWER_TYPE_COLUMN},
{fix_indent(reviewer_kind_sql("reviews.author_login", "reviews.author_type"), indent_level=4)} AS {REVIEWER_KIND_COLUMN},
    prs.author_login AS {PR_AUTHOR_LOGIN_COLUMN},
{fix_indent(author_kind_sql("prs.author_login", "prs.author_type"), indent_level=4)} AS {PR_AUTHOR_KIND_COLUMN},
    reviews.state AS {STATE_COLUMN},
    reviews.submitted_at AS {SUBMITTED_AT_COLUMN},
    reviews.comment_count AS {COMMENT_COUNT_COLUMN},
    reviews.body_length AS {BODY_LENGTH_COLUMN},
    review_events.{REVIEW_ROUND_COLUMN}
FROM review_events
JOIN prs
USING (repository_full_name, pr_number)
JOIN `{{project_id}}.{REVIEWS_ADDRESS.to_str()}` reviews
USING (repository_full_name, pr_number, crawl_id, {REVIEW_ID_COLUMN})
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
        String(
            name=REVIEW_ID_COLUMN,
            description="GitHub's GraphQL node id for the review.",
            mode="REQUIRED",
        ),
        String(
            name=REVIEWER_LOGIN_COLUMN,
            description="GitHub login of the reviewer. Null for a deleted account.",
            mode="NULLABLE",
        ),
        String(
            name=REVIEWER_TYPE_COLUMN,
            description=(
                "GraphQL type of the reviewer account, such as User or Bot. Null "
                "for a deleted account."
            ),
            mode="NULLABLE",
        ),
        String(
            name=REVIEWER_KIND_COLUMN,
            description=(
                "human, agent or automation. AI review bots such as Copilot code "
                "review are agents. See reviewer_kind_sql in exclusions.py."
            ),
            mode="REQUIRED",
        ),
        String(
            name=PR_AUTHOR_LOGIN_COLUMN,
            description="GitHub login of the PR author. Null for a deleted account.",
            mode="NULLABLE",
        ),
        String(
            name=PR_AUTHOR_KIND_COLUMN,
            description=(
                "human, agent or automation. See author_kind_sql in exclusions.py. "
                "On an agent PR, the person who ran the agent can be the reviewer."
            ),
            mode="REQUIRED",
        ),
        String(
            name=STATE_COLUMN,
            description="Review state, such as APPROVED, CHANGES_REQUESTED, COMMENTED or DISMISSED.",
            mode="NULLABLE",
        ),
        Timestamp(
            name=SUBMITTED_AT_COLUMN,
            description=(
                "When the review was submitted, which is also when its inline "
                "comments reached the PR author."
            ),
            mode="REQUIRED",
        ),
        Integer(
            name=COMMENT_COUNT_COLUMN,
            description="Number of inline comments GitHub reports on the review.",
            mode="NULLABLE",
        ),
        Integer(
            name=BODY_LENGTH_COLUMN,
            description="Length in characters of the review's top-level body.",
            mode="NULLABLE",
        ),
        Integer(
            name=REVIEW_ROUND_COLUMN,
            description=(
                "The reviewer's round of work on the PR, as in pr_review_requests. "
                "A review with no new request stays in the current round, and a "
                "deleted account's review is always its own round 1."
            ),
            mode="REQUIRED",
        ),
    ]


PR_REVIEWS_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_REVIEWS_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=[REPOSITORY_FULL_NAME_COLUMN],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_REVIEWS_VIEW_BUILDER.build_and_print()
