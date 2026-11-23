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
"""One row per pull request with its identity, its state as of the latest crawl and
its author_kind.

For example, if the latest crawl has these pull_requests rows (columns abridged):

    pr_number  author_login  author_type  state   title
    1          alice         User         MERGED  Fix the login redirect
    2          dependabot    Bot          OPEN    Bump requests to 2.32.4
    3          claude        Bot          OPEN    Add retries to the crawler

...this view returns:

    pr_number  author_kind  state   title
    1          human        MERGED  Fix the login redirect
    2          automation   OPEN    Bump requests to 2.32.4
    3          agent        OPEN    Add retries to the crawler

Every PR is a row whatever its author_kind, so a reader who wants headline numbers
filters to human.
"""
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import (
    BigQueryViewColumn,
    Bool,
    Integer,
    String,
    Timestamp,
)
from recidiviz.github.metrics.tables import PULL_REQUESTS_ADDRESS
from recidiviz.monitoring.eng_metrics.dataset_config import ENG_METRICS_DATASET
from recidiviz.monitoring.eng_metrics.exclusions import author_kind_sql
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.metadata import local_project_id_override
from recidiviz.utils.string_formatting import fix_indent

PR_STAGE_TIMES_VIEW_ID = "pr_stage_times"

_VIEW_DESCRIPTION = """One row per pull request in the measured repos, from its
latest crawl. Every PR is a row, labeled by author_kind; filter to human for
headline numbers.
"""

# The alias of the PR row in the final select.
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
    {_PR_ALIAS}.crawled_at
FROM prs AS {_PR_ALIAS}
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
