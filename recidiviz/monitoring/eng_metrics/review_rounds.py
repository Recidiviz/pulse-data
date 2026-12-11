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
"""Query builders that number the review requests on each pull request, for the
review views.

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
"""
from recidiviz.github.metrics.tables import TIMELINE_ITEMS_ADDRESS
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
