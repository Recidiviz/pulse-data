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
"""Tests for the eng_metrics.pr_reviewer_counts view."""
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
from recidiviz.monitoring.eng_metrics.pr_reviewer_counts import (
    PR_REVIEWER_COUNTS_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_reviews import PR_REVIEWS_VIEW_BUILDER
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
    submitted_at: datetime,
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


# PR 1 by erin, created at 08:00 with is_draft false at crawl time, and read by
# crawl c1. Most tests put their events on it.
_ERIN_PR_1 = _pull_request(
    pr_number=1,
    crawl_id="c1",
    crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
    author_login="erin",
    author_type="User",
    created_at=_t(-7200),
    is_draft=False,
)

_COUNT_COLUMNS = [
    "human_reviewer_count",
    "agent_reviewer_count",
    "requested_person_count",
    "requested_team_count",
]


class PrReviewerCountsViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_REVIEWER_COUNTS_VIEW_BUILDER."""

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
        """Loads input_rows into their tables, builds the parent views with their
        real queries, then checks the listed columns of every view row, ordered by
        pr_number. A table not in input_rows is empty.
        """
        for address, rows in input_rows.items():
            self.load_rows_into_table(address=address, data=rows)
        self._materialize(PR_LATEST_CRAWL_VIEW_BUILDER)
        self._materialize(PR_STATE_INTERVALS_VIEW_BUILDER)
        self._materialize(PR_REVIEW_REQUESTS_VIEW_BUILDER)
        self._materialize(PR_REVIEWS_VIEW_BUILDER)
        view_query = PR_REVIEWER_COUNTS_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=(
                f"SELECT {', '.join(columns)} FROM ({view_query}) ORDER BY pr_number"
            ),
            expected_result=expected_result,
        )

    def test_pr_with_nothing_has_zeros(self) -> None:
        self._run_view_test(
            input_rows={PULL_REQUESTS_ADDRESS: [_ERIN_PR_1]},
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 0,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_swap_team_one_reviewer(self) -> None:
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
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(200),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 1,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 3,
                    "requested_team_count": 1,
                },
            ],
        )

    def test_agent_and_human(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="claude",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(200),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 1,
                    "agent_reviewer_count": 1,
                    "requested_person_count": 0,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_person_requested_twice_counts_once(self) -> None:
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
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 1,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 1,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_automation_review_not_counted(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="dependabot",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 0,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_ai_review_bots_count_as_agents(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="copilot-pull-request-reviewer",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="coderabbitai",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r3",
                        author_login="dependabot",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 2,
                    "requested_person_count": 0,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_copilot_request_is_not_a_requested_person(self) -> None:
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
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="copilot-pull-request-reviewer",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 1,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_hand_removed_person_request_not_counted(self) -> None:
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
                        occurred_at=_t(0),
                        actor_login="erin",
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(100),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 1,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_hand_removed_team_request_not_counted(self) -> None:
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
                        occurred_at=_t(100),
                        actor_login="erin",
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 0,
                    "requested_team_count": 1,
                },
            ],
        )

    def test_request_removed_after_its_review_counted(self) -> None:
        """pr_reviews keeps a request that was removed after it was answered."""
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
                    _removed(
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
                        submitted_at=_t(50),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 1,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 1,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_deleted_accounts_count_once_each(self) -> None:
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
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_t(100),
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_t(200),
                    ),
                ],
            },
            columns=_COUNT_COLUMNS,
            expected_result=[
                {
                    "human_reviewer_count": 2,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 2,
                    "requested_team_count": 0,
                },
            ],
        )

    def test_two_prs_count_separately(self) -> None:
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
                        created_at=_t(-7200),
                        is_draft=False,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=2,
                        crawl_id="c1",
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
                        requested_reviewer_login=None,
                        requested_team_slug="team-a",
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
            columns=[
                "repository_full_name",
                "pr_number",
                "human_reviewer_count",
                "agent_reviewer_count",
                "requested_person_count",
                "requested_team_count",
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "human_reviewer_count": 1,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 0,
                    "requested_team_count": 0,
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 2,
                    "human_reviewer_count": 0,
                    "agent_reviewer_count": 0,
                    "requested_person_count": 1,
                    "requested_team_count": 1,
                },
            ],
        )
