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
"""Tests for the eng_metrics.pr_reviews view."""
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


def _at(hour: int) -> datetime:
    """Returns the time on Monday 2026-10-05 UTC, the day of _BASE_TIME."""
    return datetime(2026, 10, 5, hour, tzinfo=timezone.utc)


def _pull_request(
    *,
    pr_number: int,
    crawl_id: str,
    crawled_at: datetime,
    author_login: str | None,
    author_type: str | None,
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
    comment_count: int | None,
    body_length: int | None,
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
        "comment_count": comment_count,
        "body_length": body_length,
    }


# PR 1 by erin, read by crawl c1. Most tests put their events on it.
_ERIN_PR_1 = _pull_request(
    pr_number=1,
    crawl_id="c1",
    crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
    author_login="erin",
    author_type="User",
)

# The columns that say which round a review is in.
_ROUND_COLUMNS = ["review_id", "reviewer_login", "review_round"]

# The columns that say which round a review is in and how its reviewer was asked.
_ROUND_AND_SOURCE_COLUMNS = [
    "review_id",
    "reviewer_login",
    "review_round",
    "request_source",
    "via_team_slug",
    "request_index",
]


class PrReviewsViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_REVIEWS_VIEW_BUILDER."""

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
        review_id. A table not in input_rows is empty.
        """
        for address, rows in input_rows.items():
            self.load_rows_into_table(address=address, data=rows)
        self._materialize(PR_LATEST_CRAWL_VIEW_BUILDER)
        self._materialize(PR_STATE_INTERVALS_VIEW_BUILDER)
        self._materialize(PR_REVIEW_REQUESTS_VIEW_BUILDER)
        view_query = PR_REVIEWS_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=(
                f"SELECT {', '.join(columns)} FROM ({view_query}) ORDER BY review_id"
            ),
            expected_result=expected_result,
        )

    def test_two_reviewers_each_have_round_1(self) -> None:
        """If both reviewers shared one stream of rounds, bob's request after
        alice's review would start round 2.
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
                        requested_reviewer_login="bob",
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
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(300),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                },
                {
                    "review_id": "r2",
                    "reviewer_login": "bob",
                    "review_round": 1,
                },
            ],
        )

    def test_review_with_no_request(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "repository_full_name",
                "pr_number",
                "crawl_id",
                "review_id",
                "reviewer_login",
                "reviewer_type",
                "reviewer_kind",
                "pr_author_login",
                "pr_author_kind",
                "state",
                "submitted_at",
                "comment_count",
                "body_length",
                "review_round",
                "request_source",
                "via_team_slug",
                "request_index",
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c1",
                    "review_id": "r1",
                    "reviewer_login": "dave",
                    "reviewer_type": "User",
                    "reviewer_kind": "human",
                    "pr_author_login": "erin",
                    "pr_author_kind": "human",
                    "state": "COMMENTED",
                    "submitted_at": _at(11),
                    "comment_count": 2,
                    "body_length": 40,
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                },
            ],
        )

    def test_pending_review_dropped(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    # The view reads a null submitted_at as a PENDING review.
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=None,
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "dave",
                    "review_round": 1,
                },
            ],
        )

    def test_author_review_dropped(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="erin",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "dave",
                    "review_round": 1,
                },
            ],
        )

    def test_deleted_accounts(self) -> None:
        """A deleted reviewer and a deleted PR author both count as human. A
        deleted account has a null login, so the request and the two reviews never
        share a round. If they did, the reviews would be named.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login=None,
                        author_type=None,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(0),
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
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_t(200),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "review_id",
                "reviewer_login",
                "review_round",
                "request_source",
                "via_team_slug",
                "request_index",
                "reviewer_kind",
                "pr_author_kind",
            ],
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": None,
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                    "reviewer_kind": "human",
                    "pr_author_kind": "human",
                },
                {
                    "review_id": "r2",
                    "reviewer_login": None,
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                    "reviewer_kind": "human",
                    "pr_author_kind": "human",
                },
            ],
        )

    def test_bot_review_kept(self) -> None:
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
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "review_id",
                "reviewer_login",
                "review_round",
                "reviewer_kind",
            ],
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "claude",
                    "review_round": 1,
                    "reviewer_kind": "agent",
                },
            ],
        )

    def test_ai_review_bots_are_agents(self) -> None:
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
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="coderabbitai",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r3",
                        author_login="dependabot",
                        author_type="Bot",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=["review_id", "reviewer_login", "reviewer_kind"],
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "copilot-pull-request-reviewer",
                    "reviewer_kind": "agent",
                },
                {
                    "review_id": "r2",
                    "reviewer_login": "coderabbitai",
                    "reviewer_kind": "agent",
                },
                {
                    "review_id": "r3",
                    "reviewer_login": "dependabot",
                    "reviewer_kind": "automation",
                },
            ],
        )

    def test_review_on_agent_pr(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login="claude",
                        author_type="Bot",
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
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "review_id",
                "reviewer_login",
                "review_round",
                "pr_author_kind",
            ],
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "pr_author_kind": "agent",
                },
            ],
        )

    def test_review_dropped_in_later_crawl(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=datetime(2026, 10, 19, 2, tzinfo=timezone.utc),
                        author_login="erin",
                        author_type="User",
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=datetime(2026, 10, 20, 2, tzinfo=timezone.utc),
                        author_login="erin",
                        author_type="User",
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
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(12),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c2",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "crawl_id",
                "review_id",
                "reviewer_login",
                "review_round",
            ],
            expected_result=[
                {
                    "crawl_id": "c2",
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                },
            ],
        )

    def test_orphan_rows_ignored(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c0",
                        occurred_at=_at(10),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                    _requested(
                        pr_number=2,
                        crawl_id="c1",
                        occurred_at=_at(10),
                        actor_login="erin",
                        requested_reviewer_login="alice",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c0",
                        review_id="r1",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=2,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_COLUMNS,
            expected_result=[],
        )

    def test_routed_round_with_follow_up(self) -> None:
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
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(200),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "routed",
                    "via_team_slug": "team-a",
                    "request_index": 2,
                },
                # The follow-up has no request of its own and copies the round's.
                {
                    "review_id": "r2",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "routed",
                    "via_team_slug": "team-a",
                    "request_index": 2,
                },
            ],
        )

    def test_rerequest_round_2_keeps_source(self) -> None:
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
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="alice",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_t(300),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "routed",
                    "via_team_slug": "team-a",
                    "request_index": 2,
                },
                {
                    "review_id": "r2",
                    "reviewer_login": "alice",
                    "review_round": 2,
                    "request_source": "named",
                    "via_team_slug": None,
                    "request_index": 3,
                },
            ],
        )

    def test_nudge_after_routed_stays_routed(self) -> None:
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
                        occurred_at=_t(50),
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
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "routed",
                    "via_team_slug": "team-a",
                    "request_index": 2,
                },
            ],
        )

    def test_withdrawn_request_gives_no_source(self) -> None:
        """GitHub routed alice from team-a, and her request was removed before her
        review, so the round has no live request.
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
                    _removed(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_t(1800),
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
                        submitted_at=_t(3600),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                },
            ],
        )

    def test_request_removed_and_made_again_takes_live_request(self) -> None:
        """erin toggled alice off and on in the sidebar. The first request was
        withdrawn, so the round points at the second.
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
                    _removed(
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
                        occurred_at=_t(5),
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
                        submitted_at=_t(3600),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "alice",
                    "review_round": 1,
                    "request_source": "named",
                    "via_team_slug": None,
                    "request_index": 2,
                },
            ],
        )

    def test_team_queue_review(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_at(10),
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
                        author_login="carol",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(13),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "carol",
                    "review_round": 1,
                    "request_source": "team",
                    "via_team_slug": "team-a",
                    "request_index": 1,
                },
            ],
        )

    def test_named_reviewer_does_not_take_team_queue(self) -> None:
        """bob's first review answers team-a's request too, but bob had his own
        request, so both his reviews, the later thread reply included, are named.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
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
                        requested_reviewer_login="bob",
                        requested_team_slug=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(15),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                # bob's request sorts before team-a's in the same second.
                {
                    "review_id": "r1",
                    "reviewer_login": "bob",
                    "review_round": 1,
                    "request_source": "named",
                    "via_team_slug": None,
                    "request_index": 1,
                },
                {
                    "review_id": "r2",
                    "reviewer_login": "bob",
                    "review_round": 1,
                    "request_source": "named",
                    "via_team_slug": None,
                    "request_index": 1,
                },
            ],
        )

    def test_follow_up_after_unrequested_stays_unrequested(self) -> None:
        """bob's review at 11:00 answers team-a's request, but it is a follow-up
        in a round that bob's unrequested review at 09:00 started.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_at(10),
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
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(9),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="bob",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "bob",
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                },
                {
                    "review_id": "r2",
                    "reviewer_login": "bob",
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                },
            ],
        )

    def test_second_reviewer_after_team_answered(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_at(10),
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
                        author_login="carol",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(11),
                        comment_count=2,
                        body_length=40,
                    ),
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r2",
                        author_login="dave",
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_at(12),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=_ROUND_AND_SOURCE_COLUMNS,
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": "carol",
                    "review_round": 1,
                    "request_source": "team",
                    "via_team_slug": "team-a",
                    "request_index": 1,
                },
                # carol's review already answered team-a's request.
                {
                    "review_id": "r2",
                    "reviewer_login": "dave",
                    "review_round": 1,
                    "request_source": "unrequested",
                    "via_team_slug": None,
                    "request_index": None,
                },
            ],
        )

    def test_deleted_account_review_takes_team_queue(self) -> None:
        """A deleted account counts as human, so its review answers team-a's
        request and takes the work from the team's queue.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ERIN_PR_1],
                TIMELINE_ITEMS_ADDRESS: [
                    _requested(
                        pr_number=1,
                        crawl_id="c1",
                        occurred_at=_at(10),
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
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_at(13),
                        comment_count=2,
                        body_length=40,
                    ),
                ],
            },
            columns=[
                "review_id",
                "reviewer_login",
                "review_round",
                "request_source",
                "via_team_slug",
                "request_index",
                "reviewer_kind",
            ],
            expected_result=[
                {
                    "review_id": "r1",
                    "reviewer_login": None,
                    "review_round": 1,
                    "request_source": "team",
                    "via_team_slug": "team-a",
                    "request_index": 1,
                    "reviewer_kind": "human",
                },
            ],
        )
