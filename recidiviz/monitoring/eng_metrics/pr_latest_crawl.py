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
"""One row per pull request naming the latest crawl that read it, so that views
over the github_api_raw crawl tables read one consistent snapshot of each PR.

The crawl appends rows and never updates or deletes them, so a PR has one
pull_requests row per crawl that saw it, and each crawl's child rows (reviews,
timeline items, and so on) carry the same crawl_id. Downstream views join the
raw tables to this view on (repository_full_name, pr_number, crawl_id).

For example, if pull_requests holds these rows (columns abridged):

    repository_full_name      pr_number  crawl_id  crawled_at
    Recidiviz/pulse-data  1          c1        2026-10-01 02:00:00
    Recidiviz/pulse-data  1          c2        2026-10-02 02:00:00
    Recidiviz/pulse-data  2          c1        2026-10-01 02:00:00
    Recidiviz/fork-of-a-fork  7          c1        2026-10-01 02:00:00

...this view returns:

    repository_full_name      pr_number  crawl_id  crawled_at
    Recidiviz/pulse-data  1          c2        2026-10-02 02:00:00
    Recidiviz/pulse-data  2          c1        2026-10-01 02:00:00

PR 1 resolves to its later crawl, and the fork is not in the allowlist. When two
crawls share a crawled_at, the smaller crawl_id wins so the choice is stable.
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
from recidiviz.monitoring.eng_metrics.exclusions import (
    ENG_METRICS_REPO_ALLOWLIST,
    sql_string_list,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_LATEST_CRAWL_VIEW_ID = "pr_latest_crawl"

REPOSITORY_FULL_NAME_COLUMN = "repository_full_name"
PR_NUMBER_COLUMN = "pr_number"
CRAWL_ID_COLUMN = "crawl_id"
CRAWLED_AT_COLUMN = "crawled_at"

_VIEW_DESCRIPTION = """One row per pull request in the measured repos, naming the
latest crawl that read it. The crawl appends a snapshot of each PR it reads and
never deletes, so joining a raw crawl table to this view on repository_full_name,
pr_number and crawl_id reads one consistent snapshot of the PR. The latest crawl is
the one with the greatest crawled_at, and the smaller crawl_id breaks a tie.
"""


def _build_query_template() -> str:
    """Returns the view query template."""
    repo_allowlist = sql_string_list(ENG_METRICS_REPO_ALLOWLIST)
    query_template = f"""
SELECT
    {REPOSITORY_FULL_NAME_COLUMN},
    {PR_NUMBER_COLUMN},
    {CRAWL_ID_COLUMN},
    {CRAWLED_AT_COLUMN}
FROM `{{project_id}}.{PULL_REQUESTS_ADDRESS.dataset_id}.{PULL_REQUESTS_ADDRESS.table_id}`
WHERE {REPOSITORY_FULL_NAME_COLUMN} IN ({repo_allowlist})
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY {REPOSITORY_FULL_NAME_COLUMN}, {PR_NUMBER_COLUMN}
    ORDER BY {CRAWLED_AT_COLUMN} DESC, {CRAWL_ID_COLUMN}
) = 1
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
            description=(
                "UUID of the latest crawl that read the PR. Child rows from this "
                "crawl share it."
            ),
            mode="REQUIRED",
        ),
        Timestamp(
            name=CRAWLED_AT_COLUMN,
            description="Start time of that crawl.",
            mode="REQUIRED",
        ),
    ]


PR_LATEST_CRAWL_VIEW_BUILDER = SimpleBigQueryViewBuilder(
    dataset_id=ENG_METRICS_DATASET,
    view_id=PR_LATEST_CRAWL_VIEW_ID,
    description=_VIEW_DESCRIPTION,
    view_query_template=_build_query_template(),
    schema=_schema(),
    should_materialize=True,
    clustering_fields=[REPOSITORY_FULL_NAME_COLUMN],
)

if __name__ == "__main__":
    with local_project_id_override(GCP_PROJECT_STAGING):
        PR_LATEST_CRAWL_VIEW_BUILDER.build_and_print()
