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
"""Tests for the eng_metrics.pr_state_intervals view."""
from datetime import datetime, timezone

from recidiviz.github.metrics.tables import (
    PULL_REQUESTS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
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
_CRAWLED_AT = datetime(2026, 10, 20, 2, tzinfo=timezone.utc)


def _utc(day: int, hour: int) -> datetime:
    return datetime(2026, 10, day, hour, tzinfo=timezone.utc)


def _latest_crawl_row(pr_number: int, crawl_id: str) -> dict:
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CRAWLED_AT.isoformat(),
    }


def _pr_row(
    pr_number: int, crawl_id: str, created_at: datetime | None, is_draft: bool
) -> dict:
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CRAWLED_AT.isoformat(),
        "pr_id": f"PR_{pr_number}",
        "author_login": "alice",
        "author_type": "User",
        "created_at": None if created_at is None else created_at.isoformat(),
        "is_draft": is_draft,
    }


def _timeline_row(
    pr_number: int, crawl_id: str, item_type: str, occurred_at: datetime | None
) -> dict:
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CRAWLED_AT.isoformat(),
        "item_type": item_type,
        "occurred_at": None if occurred_at is None else occurred_at.isoformat(),
        "actor_login": "alice",
    }


class PrStateIntervalsViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_STATE_INTERVALS_VIEW_BUILDER."""

    def setUp(self) -> None:
        super().setUp()
        repository = build_source_table_repository_for_yaml_managed_tables(
            project_id=None
        )
        for address in [PULL_REQUESTS_ADDRESS, TIMELINE_ITEMS_ADDRESS]:
            self.create_mock_table(
                address=address,
                schema=repository.get_config(address).schema_fields,
            )
        self.create_mock_table(
            address=PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query,
            schema=PR_LATEST_CRAWL_VIEW_BUILDER.build().bq_schema,
        )

    def _run_view_test(
        self,
        *,
        latest_crawls: list[dict],
        pull_requests: list[dict],
        timeline_items: list[dict],
        expected_result: list[dict],
    ) -> None:
        self.load_rows_into_table(
            address=PR_LATEST_CRAWL_VIEW_BUILDER.table_for_query, data=latest_crawls
        )
        self.load_rows_into_table(address=PULL_REQUESTS_ADDRESS, data=pull_requests)
        if timeline_items:
            self.load_rows_into_table(
                address=TIMELINE_ITEMS_ADDRESS, data=timeline_items
            )
        view_query = PR_STATE_INTERVALS_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=f"""
SELECT
    repository_full_name,
    pr_number,
    interval_index,
    interval_start,
    interval_end_exclusive,
    pr_state
FROM ({view_query})
ORDER BY repository_full_name, pr_number, interval_index
""",
            expected_result=expected_result,
        )

    def test_opened_ready_with_no_state_events(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            # Neither event changes the draft or closed state.
            timeline_items=[
                _timeline_row(1, "c1", "ReviewRequestedEvent", _utc(5, 10)),
                _timeline_row(1, "c1", "LabeledEvent", _utc(5, 11)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_no_timeline_rows_uses_is_draft(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=True)],
            timeline_items=[],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "draft",
                },
            ],
        )

    def test_opened_as_draft_then_readied(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            # is_draft is false now; the first draft event being a
            # ReadyForReviewEvent is what says the PR opened as a draft.
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "ReadyForReviewEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "draft",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_opened_ready_then_converted_to_draft(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            # is_draft is true now; the first draft event being a
            # ConvertToDraftEvent is what says the PR opened ready.
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=True)],
            timeline_items=[
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": None,
                    "pr_state": "draft",
                },
            ],
        )

    def test_ready_draft_ready_again(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ReadyForReviewEvent", _utc(6, 10)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": _utc(6, 10),
                    "pr_state": "draft",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 2,
                    "interval_start": _utc(6, 10),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_draft_and_ready_in_the_same_second_ends_ready(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            # Loaded ready first to show the tie order, not the load order, decides.
            timeline_items=[
                _timeline_row(1, "c1", "ReadyForReviewEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
            ],
            # The zero-length draft interval at 12:00 is dropped, and the two ready
            # intervals around it merge into one.
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_closed_then_reopened(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ReopenedEvent", _utc(6, 10)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": _utc(6, 10),
                    "pr_state": "closed",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 2,
                    "interval_start": _utc(6, 10),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_closed_and_reopened_in_the_same_second_ends_open(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            # Loaded reopened first to show the tie order, not the load order,
            # decides.
            timeline_items=[
                _timeline_row(1, "c1", "ReopenedEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_two_events_of_one_type_in_the_same_second(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=True)],
            timeline_items=[
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": None,
                    "pr_state": "draft",
                },
            ],
        )

    def test_event_before_created_at_applies_at_created_at(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 8)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "closed",
                },
            ],
        )

    def test_event_with_null_occurred_at_is_ignored(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "ClosedEvent", None),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_pr_with_null_created_at_is_dropped(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1"), _latest_crawl_row(2, "c1")],
            pull_requests=[
                _pr_row(1, "c1", None, is_draft=False),
                _pr_row(2, "c1", _utc(5, 9), is_draft=False),
            ],
            timeline_items=[],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 2,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_draft_then_closed_closed_wins_and_draft_resumes_on_reopen(
        self,
    ) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=True)],
            timeline_items=[
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 12)),
                _timeline_row(1, "c1", "ReopenedEvent", _utc(6, 10)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "draft",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": _utc(6, 10),
                    "pr_state": "closed",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 2,
                    "interval_start": _utc(6, 10),
                    "interval_end_exclusive": None,
                    "pr_state": "draft",
                },
            ],
        )

    def test_merged_gives_one_closed_interval(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1")],
            pull_requests=[_pr_row(1, "c1", _utc(5, 9), is_draft=False)],
            timeline_items=[
                _timeline_row(1, "c1", "MergedEvent", _utc(5, 15)),
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 15)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 15),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 15),
                    "interval_end_exclusive": None,
                    "pr_state": "closed",
                },
            ],
        )

    def test_rows_from_an_older_crawl_are_ignored(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c2")],
            pull_requests=[
                _pr_row(1, "c1", _utc(5, 9), is_draft=True),
                _pr_row(1, "c2", _utc(5, 9), is_draft=False),
            ],
            # The draft event is only in crawl c1, so the c2 snapshot has none.
            timeline_items=[
                _timeline_row(1, "c1", "ConvertToDraftEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )

    def test_events_on_one_pr_do_not_change_another(self) -> None:
        self._run_view_test(
            latest_crawls=[_latest_crawl_row(1, "c1"), _latest_crawl_row(2, "c1")],
            pull_requests=[
                _pr_row(1, "c1", _utc(5, 9), is_draft=False),
                _pr_row(2, "c1", _utc(5, 9), is_draft=False),
            ],
            timeline_items=[
                _timeline_row(1, "c1", "ClosedEvent", _utc(5, 12)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": _utc(5, 12),
                    "pr_state": "ready",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "interval_index": 1,
                    "interval_start": _utc(5, 12),
                    "interval_end_exclusive": None,
                    "pr_state": "closed",
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 2,
                    "interval_index": 0,
                    "interval_start": _utc(5, 9),
                    "interval_end_exclusive": None,
                    "pr_state": "ready",
                },
            ],
        )
