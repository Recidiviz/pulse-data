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
"""Tests for the eng_metrics.pr_review_requests view."""
from datetime import datetime, timedelta, timezone

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.github.metrics.tables import (
    PULL_REQUESTS_ADDRESS,
    REVIEWS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_review_requests import (
    PR_REVIEW_REQUESTS_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_state_intervals import (
    PR_STATE_INTERVALS_VIEW_BUILDER,
)
from recidiviz.source_tables.yaml_managed.collect_yaml_managed_source_table_configs import (
    build_source_table_repository_for_yaml_managed_tables,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_REPO = "Recidiviz/pulse-data"

# The view never reads crawled_at on a child row, so every child row gets this one.
_CHILD_CRAWLED_AT = datetime(2026, 10, 20, 2, tzinfo=timezone.utc)

# Monday 2026-10-05 10:00 UTC. Every test times its events from here.
_BASE_TIME = datetime(2026, 10, 5, 10, tzinfo=timezone.utc)


def _t(seconds: int) -> datetime:
    """Returns the time the given number of seconds after _BASE_TIME."""
    return _BASE_TIME + timedelta(seconds=seconds)


def _at(hour: int, minute: int = 0) -> datetime:
    """Returns the time on Monday 2026-10-05 UTC, the day of _BASE_TIME."""
    return datetime(2026, 10, 5, hour, minute, tzinfo=timezone.utc)


def _pull_request(
    *,
    pr_number: int,
    crawl_id: str,
    crawled_at: datetime,
    author_login: str | None,
    author_type: str | None,
    created_at: datetime,
    is_draft: bool,
) -> dict:
    """A pull_requests row in _REPO. pr_id is required by the table, and the view
    never reads it.
    """
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": crawled_at,
        "pr_id": f"PR_{pr_number}",
        "author_login": author_login,
        "author_type": author_type,
        "created_at": created_at,
        "is_draft": is_draft,
    }


def _requested(
    *,
    pr_number: int,
    crawl_id: str,
    occurred_at: datetime,
    actor_login: str | None,
    requested_reviewer_login: str | None,
    requested_team_slug: str | None,
) -> dict:
    """A ReviewRequestedEvent row in timeline_items in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "item_type": "ReviewRequestedEvent",
        "occurred_at": occurred_at,
        "actor_login": actor_login,
        "requested_reviewer_login": requested_reviewer_login,
        "requested_team_slug": requested_team_slug,
    }


def _removed(
    *,
    pr_number: int,
    crawl_id: str,
    occurred_at: datetime,
    actor_login: str | None,
    requested_reviewer_login: str | None,
    requested_team_slug: str | None,
) -> dict:
    """A ReviewRequestRemovedEvent row in timeline_items in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "item_type": "ReviewRequestRemovedEvent",
        "occurred_at": occurred_at,
        "actor_login": actor_login,
        "requested_reviewer_login": requested_reviewer_login,
        "requested_team_slug": requested_team_slug,
    }


def _review(
    *,
    pr_number: int,
    crawl_id: str,
    review_id: str,
    author_login: str | None,
    author_type: str | None,
    state: str,
    submitted_at: datetime | None,
) -> dict:
    """A reviews row in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "review_id": review_id,
        "author_login": author_login,
        "author_type": author_type,
        "state": state,
        "submitted_at": submitted_at,
    }


def _timeline_item(
    *, pr_number: int, crawl_id: str, item_type: str, occurred_at: datetime
) -> dict:
    """A timeline_items row in _REPO that changes the PR's state, such as a
    ReadyForReviewEvent or a ClosedEvent. The views never read actor_login on it.
    """
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "item_type": item_type,
        "occurred_at": occurred_at,
    }


# PR 1 by erin, created at 08:00 with is_draft false at crawl time, and read by
# crawl c1. Most tests put their events on it.
_ERIN_PR_1 = _pull_request(
    pr_number=1,
    crawl_id="c1",
    crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
    author_login="erin",
    author_type="User",
    created_at=_at(8),
    is_draft=False,
)

# The columns the request source tests check.
_SOURCE_COLUMNS = [
    "request_index",
    "requested_login",
    "requested_team_slug",
    "request_source",
    "assigned_from_team_slug",
    "auto_assigned",
    "removed_at",
]

# The columns the answer tests check.
_ANSWER_COLUMNS = [
    "request_index",
    "requested_login",
    "requested_team_slug",
    "removed_at",
    "answered_at",
    "answered_by_login",
    "answering_review_id",
    "response_hours",
    "response_business_hours",
]


class PrReviewRequestsViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_REVIEW_REQUESTS_VIEW_BUILDER."""

    def setUp(self) -> None:
        super().setUp()
        repository = build_source_table_repository_for_yaml_managed_tables(
            project_id=None
        )
        for address in [PULL_REQUESTS_ADDRESS, TIMELINE_ITEMS_ADDRESS, REVIEWS_ADDRESS]:
            self.create_mock_table(
                address=address,
                schema=repository.get_config(address).schema_fields,
            )
        # Creates the eng_metrics dataset. _run_view_test replaces the table with
        # the materialized view.
        self.create_mock_table(
            address=PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query,
            schema=PR_LATEST_CRAWL_VIEW_BUILDER.build().bq_schema,
        )

    def _materialize(self, builder: SimpleBigQueryViewBuilder) -> None:
        """Runs the builder's real view query over the loaded rows and writes the
        result to its materialized table.
        """
        view = builder.build()
        self.bq_client.create_or_update_view(view)
        self.bq_client.materialize_view_to_table(
            view=view, use_query_cache=False, view_configuration_changed=True
        )

    def _run_view_test(
        self,
        *,
        input_rows: dict[BigQueryAddress, list[dict]],
        columns: list[str],
        expected_result: list[dict],
    ) -> None:
        """Loads input_rows into their tables, builds pr_latest_crawl and
        pr_state_intervals with their real queries, then checks the listed columns
        of every view row, ordered by pr_number and request_index. A table not in
        input_rows is empty.
        """
        for address, rows in input_rows.items():
            self.load_rows_into_table(address=address, data=rows)
        self._materialize(PR_LATEST_CRAWL_VIEW_BUILDER)
        self._materialize(PR_STATE_INTERVALS_VIEW_BUILDER)
        view_query = PR_REVIEW_REQUESTS_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=(
                f"SELECT {', '.join(columns)} FROM ({view_query}) "
                "ORDER BY pr_number, request_index"
            ),
            expected_result=expected_result,
        )

    def test_swap_three_people_same_second(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="carol",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                # The swap removal is not a removal of the team request.
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 3,
                    "requested_login": "bob",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 4,
                    "requested_login": "carol",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_people_before_removal_still_routed(self) -> None:
        """GitHub can record the person requests a second or two before it removes
        the team request.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(2),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_person_request_second_before_team_request_is_routed(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(2),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
            ],
        )

    def test_person_request_three_seconds_before_team_request_is_named(
        self,
    ) -> None:
        """The request is within ROUTED_REQUEST_MAX_SECONDS_FROM_SWAP of the swap
        removal, but GitHub never stamps a routed request that long before its team
        request.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(3),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(4),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
            ],
        )

    def test_late_removal_is_not_swap(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(30),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(30),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                # The removal came 30 seconds after the request, so GitHub did not
                # swap the team.
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": False,
                    "removed_at": _t(30),
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_hand_pick_after_swap_is_named(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(25),
                        actor_login="erin",
                        requested_reviewer_login="dave",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                # 24 seconds after the swap removal, so erin picked dave by hand.
                {
                    "request_index": 3,
                    "requested_login": "dave",
                    "requested_team_slug": None,
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_copilot_request_in_swap_second_is_named(self) -> None:
        """GitHub never picks the Copilot review bot from a team."""
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="copilot-pull-request-reviewer",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 3,
                    "requested_login": "copilot-pull-request-reviewer",
                    "requested_team_slug": None,
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_deleted_account_request_in_swap_second_is_named(self) -> None:
        """A request with neither a login nor a team is to a deleted account or a
        deleted team, so it is never routed.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": None,
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 3,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_two_teams_swapped_same_second(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-b",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-b",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                # Requests in the same second are numbered by team slug.
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-b",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                # Both swaps are near alice's request, and team-a's request has the
                # lower request_index.
                {
                    "request_index": 3,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_two_teams_swapped_at_different_seconds(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-b",
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(2),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-b",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(2),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_SOURCE_COLUMNS,
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-b",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": True,
                    "removed_at": None,
                },
                # Both swaps are near each person's request. Each person goes to
                # the team whose removal came in the same second as their request.
                {
                    "request_index": 3,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-a",
                    "auto_assigned": None,
                    "removed_at": None,
                },
                {
                    "request_index": 4,
                    "requested_login": "bob",
                    "requested_team_slug": None,
                    "request_source": "routed",
                    "assigned_from_team_slug": "team-b",
                    "auto_assigned": None,
                    "removed_at": None,
                },
            ],
        )

    def test_kept_team_request(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=[
                "request_index",
                "requested_login",
                "requested_team_slug",
                "request_source",
                "assigned_from_team_slug",
                "auto_assigned",
                "review_round",
                "removed_at",
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "request_source": "team",
                    "assigned_from_team_slug": None,
                    "auto_assigned": False,
                    # A team request has no round; rounds belong to people.
                    "review_round": None,
                    "removed_at": None,
                },
            ],
        )

    def test_removal_after_rerequest_withdraws_only_the_rerequest(self) -> None:
        """The removal comes after the second request to alice, so it withdraws
        only that one. removed_at stops at the next request to the same person, so
        the first request keeps a null removed_at.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(200),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(300),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["request_index", "requested_login", "removed_at"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "removed_at": None},
                {"request_index": 2, "requested_login": "alice", "removed_at": _t(300)},
            ],
        )

    def test_deleted_account_request(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(100),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=[
                "request_index",
                "requested_login",
                "requested_team_slug",
                "request_source",
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": None,
                    "request_source": "named",
                },
            ],
        )

    def test_latest_crawl_only(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 19, 2, tzinfo=timezone.utc),
                        author_login="erin",
                        author_type="User",
                        created_at=_at(8),
                        is_draft=False,
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login="erin",
                        author_type="User",
                        created_at=_at(8),
                        is_draft=False,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    # A request that was deleted on GitHub before crawl c2.
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(10),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    # dave asks alice to review erin's PR, so the actor is not the
                    # PR author.
                    _requested(
                        pr_number=1,
                        crawl_id="c2",
                        occurred_at=_t(10),
                        actor_login="dave",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=[
                "repository_full_name",
                "pr_number",
                "crawl_id",
                "request_index",
                "requested_login",
                "requested_team_slug",
                "actor_login",
                "pr_author_login",
                "pr_author_kind",
                "requested_at",
                "request_source",
                "assigned_from_team_slug",
                "auto_assigned",
                "review_round",
                "removed_at",
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c2",
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "actor_login": "dave",
                    "pr_author_login": "erin",
                    "pr_author_kind": "human",
                    "requested_at": _t(10),
                    "request_source": "named",
                    "assigned_from_team_slug": None,
                    "auto_assigned": None,
                    "review_round": 1,
                    "removed_at": None,
                },
            ],
        )

    def test_rows_without_pull_requests_row_ignored(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    # Crawl c9 of PR 1 and PR 2 have no pull_requests row.
                    _requested(
                        pr_number=1,
                        crawl_id="c9",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=2,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="carol",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["pr_number", "crawl_id", "request_index", "requested_login"],
            expected_result=[
                {
                    "pr_number": 1,
                    "crawl_id": "c1",
                    "request_index": 1,
                    "requested_login": "alice",
                },
            ],
        )

    def test_same_second_requests_number_people_first(self) -> None:
        """Requests in one second are numbered person requests first, a deleted
        account's before any login, then teams by slug.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-b",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["request_index", "requested_login", "requested_team_slug"],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": None,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                },
                {
                    "request_index": 3,
                    "requested_login": "bob",
                    "requested_team_slug": None,
                },
                {
                    "request_index": 4,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                },
                {
                    "request_index": 5,
                    "requested_login": None,
                    "requested_team_slug": "team-b",
                },
            ],
        )

    def test_agent_pr_author_kind(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login="claude",
                        author_type="Bot",
                        created_at=_at(8),
                        is_draft=False,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="claude",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["request_index", "pr_author_login", "pr_author_kind"],
            expected_result=[
                {
                    "request_index": 1,
                    "pr_author_login": "claude",
                    "pr_author_kind": "agent",
                },
            ],
        )

    def test_two_prs_number_separately(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _ERIN_PR_1,
                    _pull_request(
                        pr_number=2,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login="erin",
                        author_type="User",
                        created_at=_at(8),
                        is_draft=False,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=2,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=2,
                        crawl_id="c1",
                        occurred_at=_t(10),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["pr_number", "request_index", "requested_login"],
            expected_result=[
                {"pr_number": 1, "request_index": 1, "requested_login": "alice"},
                {"pr_number": 2, "request_index": 1, "requested_login": "alice"},
                {"pr_number": 2, "request_index": 2, "requested_login": "bob"},
            ],
        )

    def test_rerequest_after_review_is_round_2(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(200),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "review_round": 1},
                {"request_index": 2, "requested_login": "alice", "review_round": 2},
            ],
        )

    def test_nudge_before_review_same_round(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(50),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "review_round": 1},
                {"request_index": 2, "requested_login": "alice", "review_round": 1},
            ],
        )

    def test_unrequested_review_then_request_is_round_2(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(100),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(0),
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "review_round": 2},
            ],
        )

    def test_review_and_request_same_second(self) -> None:
        """The request sorts before a review in the same second, so the review
        stays in the request's round.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(0),
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "review_round": 1},
            ],
        )

    def test_each_reviewer_has_own_rounds(self) -> None:
        """If alice and bob shared one stream of rounds, bob's second request,
        after alice's review, would start round 2.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(10),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(200),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(300),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": "alice", "review_round": 1},
                {"request_index": 2, "requested_login": "bob", "review_round": 1},
                {"request_index": 3, "requested_login": "bob", "review_round": 1},
                # alice reviewed before this request, so it starts her round 2.
                {"request_index": 4, "requested_login": "alice", "review_round": 2},
            ],
        )

    def test_deleted_account_rounds(self) -> None:
        """A deleted account has a null login, so its requests and reviews never
        share a round. If they did, the two requests would be rounds 2 and 3.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(100),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(200),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_t(0),
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_t(150),
                    ),
                ],
            },
            columns=["request_index", "requested_login", "review_round"],
            expected_result=[
                {"request_index": 1, "requested_login": None, "review_round": 1},
                {"request_index": 2, "requested_login": None, "review_round": 1},
            ],
        )

    def _run_answer_test(
        self,
        *,
        pull_requests: list[dict],
        timeline_items: list[dict],
        reviews: list[dict],
        expected_result: list[dict],
    ) -> None:
        """Runs _run_view_test with these rows and checks _ANSWER_COLUMNS."""
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: pull_requests,
                TIMELINE_ITEMS_ADDRESS: timeline_items,
                REVIEWS_ADDRESS: reviews,
            },
            columns=_ANSWER_COLUMNS,
            expected_result=expected_result,
        )

    def test_person_request_answered(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(12),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
            ],
        )

    def test_one_review_answers_nudge_and_request(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(11),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(12),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
            ],
        )

    def test_removed_before_review_unanswered(self) -> None:
        """A review after the request was withdrawn does not answer it."""
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _removed(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10, 30),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": _at(10, 30),
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_review_in_removal_second_answers(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _removed(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(11),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": _at(11),
                    "answered_at": _at(11),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
            ],
        )

    def test_deleted_account_review_never_answers_deleted_account_request(
        self,
    ) -> None:
        """The request and the review may be from two different deleted
        accounts, so a null login never matches.
        """
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=None,
                    author_type=None,
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_pending_request_unanswered(self) -> None:
        """The request is still open at crawl time, so it has no answer, and no
        wait rather than a wait up to now.
        """
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_team_request_removed_before_review_unanswered(self) -> None:
        """erin removed team-a's request by hand, 30 minutes after making it, so
        bob's later review does not answer it.
        """
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
                _removed(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10, 30),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": _at(10, 30),
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_team_request_answered_by_first_human(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="claude",
                    author_type="Bot",
                    state="COMMENTED",
                    submitted_at=_at(10, 5),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(13),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": _at(13),
                    "answered_by_login": "bob",
                    "answering_review_id": "r2",
                    "response_hours": 3.0,
                    "response_business_hours": 3.0,
                },
            ],
        )

    def test_team_request_answered_by_named_reviewer(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(15),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(11),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": _at(11),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
            ],
        )

    def test_team_request_after_all_reviews_unanswered(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(9),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_follow_up_answers_team_request(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(9),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": _at(11),
                    "answered_by_login": "bob",
                    "answering_review_id": "r2",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
            ],
        )

    def test_one_review_answers_two_team_requests(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-b",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="carol",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(12),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "carol",
                    "answering_review_id": "r1",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-b",
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "carol",
                    "answering_review_id": "r1",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
            ],
        )

    def test_swapped_team_request_has_no_answer(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
                _removed(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(11),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
                {
                    "request_index": 2,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": None,
                    "answered_by_login": None,
                    "answering_review_id": None,
                    "response_hours": None,
                    "response_business_hours": None,
                },
            ],
        )

    def test_author_review_never_answers(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login=None,
                    requested_team_slug="team-a",
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="erin",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(10, 30),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="bob",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(12),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": None,
                    "requested_team_slug": "team-a",
                    "removed_at": None,
                    "answered_at": _at(12),
                    "answered_by_login": "bob",
                    "answering_review_id": "r2",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
            ],
        )

    def test_same_second_review_answers(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(10),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(10),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 0.0,
                    "response_business_hours": 0.0,
                },
            ],
        )

    def test_wait_over_weekend(self) -> None:
        """The weekend window runs from Friday 22:00 to Monday 01:00 Pacific, so 51
        of the 55 hours are left out of business hours.
        """
        # Friday 2026-10-09 20:00 Pacific.
        requested_at = datetime(2026, 10, 10, 3, tzinfo=timezone.utc)
        # Monday 2026-10-12 03:00 Pacific.
        submitted_at = datetime(2026, 10, 12, 10, tzinfo=timezone.utc)
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=requested_at,
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=submitted_at,
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": submitted_at,
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 55.0,
                    "response_business_hours": 4.0,
                },
            ],
        )

    def test_request_while_draft_starts_at_ready(self) -> None:
        """The PR's first draft event is a ReadyForReviewEvent, so it opened as a
        draft and became ready at 12:00.
        """
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _timeline_item(
                    pr_number=1,
                    crawl_id="c1",
                    item_type="ReadyForReviewEvent",
                    occurred_at=_at(12),
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(13),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(13),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
            ],
        )

    def test_closed_and_reopened_pauses(self) -> None:
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _timeline_item(
                    pr_number=1,
                    crawl_id="c1",
                    item_type="ClosedEvent",
                    occurred_at=_at(11),
                ),
                _timeline_item(
                    pr_number=1,
                    crawl_id="c1",
                    item_type="ReopenedEvent",
                    occurred_at=_at(14),
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(15),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(15),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 2.0,
                    "response_business_hours": 2.0,
                },
            ],
        )

    def test_rerequest_wait(self) -> None:
        """The second request is round 2 (see test_rerequest_after_review_is_round_2),
        and its wait runs to the review after it.
        """
        self._run_answer_test(
            pull_requests=[_ERIN_PR_1],
            timeline_items=[
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(10),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
                _requested(
                    pr_number=1,
                    crawl_id="c1",
                    occurred_at=_at(12),
                    actor_login="erin",
                    requested_reviewer_login="alice",
                    requested_team_slug=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(11),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="alice",
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_at(16),
                ),
            ],
            expected_result=[
                {
                    "request_index": 1,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(11),
                    "answered_by_login": "alice",
                    "answering_review_id": "r1",
                    "response_hours": 1.0,
                    "response_business_hours": 1.0,
                },
                {
                    "request_index": 2,
                    "requested_login": "alice",
                    "requested_team_slug": None,
                    "removed_at": None,
                    "answered_at": _at(16),
                    "answered_by_login": "alice",
                    "answering_review_id": "r2",
                    "response_hours": 4.0,
                    "response_business_hours": 4.0,
                },
            ],
        )
