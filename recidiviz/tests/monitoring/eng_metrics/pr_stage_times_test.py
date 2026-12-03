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
"""Tests for the eng_metrics.pr_stage_times view."""
from datetime import datetime, timezone
from typing import Any, Sequence

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.github.metrics.tables import (
    COMMITS_ADDRESS,
    ISSUE_COMMENTS_ADDRESS,
    PULL_REQUESTS_ADDRESS,
    REVIEW_COMMENTS_ADDRESS,
    REVIEWS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.dataset_config import (
    GITHUB_EVENTS_ARCHIVE_ADDRESS,
)
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.monitoring.eng_metrics.pr_stage_times import PR_STAGE_TIMES_VIEW_BUILDER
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
_PR_STATE_INTERVALS_ADDRESS = PR_STATE_INTERVALS_VIEW_BUILDER.table_for_query

# The view never reads crawled_at on a child row, so every child row gets this one.
_CHILD_CRAWLED_AT = datetime(2026, 10, 20, 2, tzinfo=timezone.utc)


def _utc(day: int, hour: int, minute: int = 0) -> datetime:
    """Returns a UTC time in October 2026."""
    return datetime(2026, 10, day, hour, minute, tzinfo=timezone.utc)


def _pull_request(
    *,
    pr_number: int,
    crawl_id: str,
    crawled_at: datetime,
    author_login: str | None,
    author_type: str | None,
    created_at: datetime,
    **other_columns: Any,
) -> dict:
    """A pull_requests row in _REPO. pr_id is required by the table, and the
    view only passes it through.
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
        **other_columns,
    }


def _interval(
    *,
    pr_number: int,
    interval_index: int,
    pr_state: str,
    interval_start: datetime,
    interval_end_exclusive: datetime | None,
) -> dict:
    """A pr_state_intervals row in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "interval_index": interval_index,
        "interval_start": interval_start,
        "interval_end_exclusive": interval_end_exclusive,
        "pr_state": pr_state,
    }


def _commit(
    *,
    pr_number: int,
    crawl_id: str,
    commit_oid: str,
    authored_at: datetime,
    committed_at: datetime,
) -> dict:
    """A commits row in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "commit_oid": commit_oid,
        "authored_at": authored_at,
        "committed_at": committed_at,
    }


def _timeline_item(
    *, pr_number: int, crawl_id: str, item_type: str, occurred_at: datetime
) -> dict:
    """A timeline_items row in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "item_type": item_type,
        "occurred_at": occurred_at,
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


def _review_comment(
    *,
    pr_number: int,
    crawl_id: str,
    comment_id: str,
    review_id: str,
    author_login: str | None,
    author_type: str | None,
    created_at: datetime,
) -> dict:
    """A review_comments row in _REPO. path is required by the table, and the view
    never reads it.
    """
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "comment_id": comment_id,
        "review_id": review_id,
        "author_login": author_login,
        "author_type": author_type,
        "created_at": created_at,
        "path": "README.md",
    }


_ALICE = "alice"
_BOB = "bob"
_CAROL = "carol"
_DAVE = "dave"

# PR 1 by alice, opened at 10:00 on the 5th. The feedback tests read it.
_ALICE_PR = _pull_request(
    pr_number=1,
    crawl_id="c1",
    crawled_at=_utc(20, 2),
    author_login=_ALICE,
    author_type="User",
    created_at=_utc(5, 10),
)
# PR 1 ready from 10:00 on the 5th and still open.
_READY_FROM_5_10 = _interval(
    pr_number=1,
    interval_index=0,
    pr_state="ready",
    interval_start=_utc(5, 10),
    interval_end_exclusive=None,
)

_FEEDBACK_AND_PICKUP_COLUMNS = [
    "first_feedback_at",
    "first_feedback_login",
    "first_feedback_kind",
    "pickup_hours",
    "pickup_business_hours",
]
_NO_FEEDBACK = {
    "first_feedback_at": None,
    "first_feedback_login": None,
    "first_feedback_kind": None,
    "pickup_hours": None,
    "pickup_business_hours": None,
}


def _issue_comment(
    *,
    pr_number: int,
    crawl_id: str,
    comment_id: str,
    author_login: str | None,
    author_type: str | None,
    created_at: datetime,
) -> dict:
    """An issue_comments row in _REPO."""
    return {
        "repository_full_name": _REPO,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": _CHILD_CRAWLED_AT,
        "comment_id": comment_id,
        "author_login": author_login,
        "author_type": author_type,
        "created_at": created_at,
    }


def _archive_event(
    *,
    delivery_id: str,
    repository_full_name: str,
    github_event_type: str,
    event_timestamp_ts: datetime,
    webhook_payload: dict,
) -> dict:
    """A github_events_archive row. event_timestamp is the string copy of
    event_timestamp_ts, and siem_source_table is required by the table; the view
    reads neither.
    """
    return {
        "delivery_id": delivery_id,
        "event_timestamp": event_timestamp_ts.isoformat(),
        "event_timestamp_ts": event_timestamp_ts,
        "github_event_type": github_event_type,
        "repository_full_name": repository_full_name,
        "webhook_payload": webhook_payload,
        "siem_source_table": "github_events_v2",
    }


# The first feedback in most approval tests.
_BOB_COMMENT_AT_5_11 = _issue_comment(
    pr_number=1,
    crawl_id="c1",
    comment_id="i1",
    author_login=_BOB,
    author_type="User",
    created_at=_utc(5, 11),
)


class PrStageTimesViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_STAGE_TIMES_VIEW_BUILDER."""

    def setUp(self) -> None:
        super().setUp()
        repository = build_source_table_repository_for_yaml_managed_tables(
            project_id=None
        )
        for address in [
            PULL_REQUESTS_ADDRESS,
            COMMITS_ADDRESS,
            TIMELINE_ITEMS_ADDRESS,
            REVIEWS_ADDRESS,
            REVIEW_COMMENTS_ADDRESS,
            ISSUE_COMMENTS_ADDRESS,
            GITHUB_EVENTS_ARCHIVE_ADDRESS,
        ]:
            self.create_mock_table(
                address=address,
                schema=repository.get_config(address).schema_fields,
            )
        self.create_mock_table(
            address=_PR_STATE_INTERVALS_ADDRESS,
            schema=PR_STATE_INTERVALS_VIEW_BUILDER.build().bq_schema,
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
        """Loads input_rows into their tables, builds pr_latest_crawl from the
        pull_requests rows with its real query, then checks the listed columns of
        every view row, ordered by pr_number. A table not in input_rows is empty.
        """
        for address, rows in input_rows.items():
            self.load_rows_into_table(address=address, data=rows)
        self._materialize(PR_LATEST_CRAWL_VIEW_BUILDER)
        view_query = PR_STAGE_TIMES_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=f"SELECT {', '.join(columns)} FROM ({view_query}) ORDER BY pr_number",
            expected_result=expected_result,
        )

    def test_every_author_kind_is_a_row(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=2,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="dependabot",
                        author_type="Bot",
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=3,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="claude",
                        author_type="Bot",
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=4,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=None,
                        author_type=None,
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=5,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="some-new-bot",
                        author_type="Bot",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                    _interval(
                        pr_number=2,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                    _interval(
                        pr_number=3,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["pr_number", "pr_url", "author_kind", "crawl_id"],
            expected_result=[
                {
                    "pr_number": 1,
                    "pr_url": "https://github.com/Recidiviz/pulse-data/pull/1",
                    "author_kind": "human",
                    "crawl_id": "c1",
                },
                {
                    "pr_number": 2,
                    "pr_url": "https://github.com/Recidiviz/pulse-data/pull/2",
                    "author_kind": "automation",
                    "crawl_id": "c1",
                },
                {
                    "pr_number": 3,
                    "pr_url": "https://github.com/Recidiviz/pulse-data/pull/3",
                    "author_kind": "agent",
                    "crawl_id": "c1",
                },
                # A deleted account has no login or type, and stays in the human
                # count.
                {
                    "pr_number": 4,
                    "pr_url": "https://github.com/Recidiviz/pulse-data/pull/4",
                    "author_kind": "human",
                    "crawl_id": "c1",
                },
                # A Bot account on no list is automation.
                {
                    "pr_number": 5,
                    "pr_url": "https://github.com/Recidiviz/pulse-data/pull/5",
                    "author_kind": "automation",
                    "crawl_id": "c1",
                },
            ],
        )

    def test_reads_the_latest_crawl_only(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(19, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                        title="Fix the login redirect",
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                        title="Fix the login redirect for expired sessions",
                    ),
                ],
            },
            columns=["pr_number", "crawl_id", "title"],
            expected_result=[
                {
                    "pr_number": 1,
                    "crawl_id": "c2",
                    "title": "Fix the login redirect for expired sessions",
                },
            ],
        )

    def test_labels_pass_through_as_an_array(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                        labels=["Type: Feature", "Team: Eng"],
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["pr_number", "ARRAY_LENGTH(labels) AS label_count"],
            expected_result=[{"pr_number": 1, "label_count": 2}],
        )

    def test_opened_ready(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=[
                "ready_at",
                "ready_at_source",
                "draft_hours",
                "draft_business_hours",
            ],
            expected_result=[
                {
                    "ready_at": _utc(5, 9),
                    "ready_at_source": "opened_ready",
                    "draft_hours": 0.0,
                    "draft_business_hours": 0.0,
                }
            ],
        )

    def test_opened_as_draft_then_readied(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="ready",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=[
                "ready_at",
                "ready_at_source",
                "draft_hours",
                "draft_business_hours",
            ],
            expected_result=[
                {
                    "ready_at": _utc(5, 12),
                    "ready_at_source": "ready_for_review_event",
                    "draft_hours": 3.0,
                    "draft_business_hours": 3.0,
                }
            ],
        )

    def test_closed_time_is_not_draft_time(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=_utc(5, 10),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="closed",
                        interval_start=_utc(5, 10),
                        interval_end_exclusive=_utc(5, 11),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=2,
                        pr_state="draft",
                        interval_start=_utc(5, 11),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=3,
                        pr_state="ready",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["ready_at", "draft_hours"],
            expected_result=[{"ready_at": _utc(5, 12), "draft_hours": 2.0}],
        )

    def test_draft_after_ready_is_not_draft_time(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=_utc(5, 10),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="draft",
                        interval_start=_utc(5, 10),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=2,
                        pr_state="ready",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["ready_at", "draft_hours", "draft_business_hours"],
            expected_result=[
                {
                    "ready_at": _utc(5, 9),
                    "draft_hours": 0.0,
                    "draft_business_hours": 0.0,
                }
            ],
        )

    def test_draft_over_the_weekend_window_has_no_business_hours(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(10, 5),
                    ),
                ],
                # Draft from Fri 22:00 to Mon 01:00 Pacific, exactly the weekend
                # window.
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(10, 5),
                        interval_end_exclusive=_utc(12, 8),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="ready",
                        interval_start=_utc(12, 8),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["ready_at", "draft_hours", "draft_business_hours"],
            expected_result=[
                {
                    "ready_at": _utc(12, 8),
                    "draft_hours": 51.0,
                    "draft_business_hours": 0.0,
                }
            ],
        )

    def test_closed_time_over_a_weekend_is_removed_once(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(9, 19),
                    ),
                ],
                # Pacific times: draft Fri 12:00 to Sat 10:00, closed until Sun 10:00,
                # draft again until Mon 03:00, then ready.
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(9, 19),
                        interval_end_exclusive=_utc(10, 17),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="closed",
                        interval_start=_utc(10, 17),
                        interval_end_exclusive=_utc(11, 17),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=2,
                        pr_state="draft",
                        interval_start=_utc(11, 17),
                        interval_end_exclusive=_utc(12, 10),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=3,
                        pr_state="ready",
                        interval_start=_utc(12, 10),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=["ready_at", "draft_hours", "draft_business_hours"],
            expected_result=[
                {
                    "ready_at": _utc(12, 10),
                    # 22 hours of draft before the close and 17 after it.
                    "draft_hours": 39.0,
                    # Fri 12:00 to 22:00 and Mon 01:00 to 03:00 Pacific.
                    "draft_business_hours": 12.0,
                }
            ],
        )

    def test_never_ready_has_null_ready_and_draft_columns(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=[
                "ready_at",
                "ready_at_source",
                "draft_hours",
                "draft_business_hours",
            ],
            expected_result=[
                {
                    "ready_at": None,
                    "ready_at_source": None,
                    "draft_hours": None,
                    "draft_business_hours": None,
                }
            ],
        )

    def test_readied_while_closed_is_ready_at_the_reopen(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                # Readied at 11:00 while closed, then reopened at 12:00.
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=_utc(5, 10),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="closed",
                        interval_start=_utc(5, 10),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=2,
                        pr_state="ready",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=[
                "ready_at",
                "ready_at_source",
                "draft_hours",
                "draft_business_hours",
            ],
            expected_result=[
                {
                    "ready_at": _utc(5, 12),
                    "ready_at_source": "ready_for_review_event",
                    # The closed interval is not draft time.
                    "draft_hours": 1.0,
                    "draft_business_hours": 1.0,
                }
            ],
        )

    def test_pr_with_no_state_intervals_has_null_ready_columns(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
            },
            columns=[
                "pr_number",
                "ready_at",
                "ready_at_source",
            ],
            expected_result=[
                {
                    "pr_number": 1,
                    "ready_at": None,
                    "ready_at_source": None,
                }
            ],
        )

    def test_merged_at_and_closed_at_pass_through(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                        merged_at=_utc(6, 15),
                        closed_at=_utc(6, 15),
                    ),
                    _pull_request(
                        pr_number=2,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                        merged_at=None,
                        closed_at=_utc(7, 11),
                    ),
                ],
            },
            columns=["pr_number", "merged_at", "closed_at"],
            expected_result=[
                {"pr_number": 1, "merged_at": _utc(6, 15), "closed_at": _utc(6, 15)},
                {"pr_number": 2, "merged_at": None, "closed_at": _utc(7, 11)},
            ],
        )

    def test_first_commit_is_earliest_authored_time(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
                # A rebase after the PR opened gave both commits a later committed
                # time; the commit authored first was committed last.
                COMMITS_ADDRESS: [
                    _commit(
                        pr_number=1,
                        crawl_id="c1",
                        commit_oid="a1",
                        authored_at=_utc(5, 8, 30),
                        committed_at=_utc(5, 10),
                    ),
                    _commit(
                        pr_number=1,
                        crawl_id="c1",
                        commit_oid="a2",
                        authored_at=_utc(5, 8),
                        committed_at=_utc(5, 11),
                    ),
                ],
            },
            columns=["first_commit_at", "coding_hours", "coding_business_hours"],
            expected_result=[
                {
                    "first_commit_at": _utc(5, 8),
                    "coding_hours": 1.0,
                    "coding_business_hours": 1.0,
                }
            ],
        )

    def test_commit_from_an_older_crawl_does_not_set_first_commit_at(self) -> None:
        self._run_view_test(
            input_rows={
                # c2 is the later crawl of PR 1.
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(19, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
                # The 06:00 commit was force-pushed away before crawl c2.
                COMMITS_ADDRESS: [
                    _commit(
                        pr_number=1,
                        crawl_id="c1",
                        commit_oid="a1",
                        authored_at=_utc(5, 6),
                        committed_at=_utc(5, 6),
                    ),
                    _commit(
                        pr_number=1,
                        crawl_id="c2",
                        commit_oid="a2",
                        authored_at=_utc(5, 8),
                        committed_at=_utc(5, 8),
                    ),
                ],
            },
            columns=["crawl_id", "first_commit_at", "coding_hours"],
            expected_result=[
                {"crawl_id": "c2", "first_commit_at": _utc(5, 8), "coding_hours": 1.0}
            ],
        )

    def test_coding_business_hours_skip_the_weekend(self) -> None:
        # Friday 13:00 to Monday 07:00 Pacific: 66 hours, 15 outside the weekend.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(12, 14),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(12, 14),
                        interval_end_exclusive=None,
                    ),
                ],
                COMMITS_ADDRESS: [
                    _commit(
                        pr_number=1,
                        crawl_id="c1",
                        commit_oid="a1",
                        authored_at=_utc(9, 20),
                        committed_at=_utc(9, 20),
                    ),
                ],
            },
            columns=["coding_hours", "coding_business_hours"],
            expected_result=[{"coding_hours": 66.0, "coding_business_hours": 15.0}],
        )

    def test_first_commit_after_created_at_has_null_coding(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
                COMMITS_ADDRESS: [
                    _commit(
                        pr_number=1,
                        crawl_id="c1",
                        commit_oid="a1",
                        authored_at=_utc(5, 10),
                        committed_at=_utc(5, 10),
                    ),
                ],
            },
            columns=["first_commit_at", "coding_hours", "coding_business_hours"],
            expected_result=[
                {
                    "first_commit_at": _utc(5, 10),
                    "coding_hours": None,
                    "coding_business_hours": None,
                }
            ],
        )

    def test_pr_with_no_child_rows_is_present(self) -> None:
        """A PR with no timeline, commit or review rows is still a row."""
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
            },
            columns=[
                "pr_number",
                "first_commit_at",
                "coding_hours",
                "ready_event_count",
                "draft_return_count",
            ],
            expected_result=[
                {
                    "pr_number": 1,
                    "first_commit_at": None,
                    "coding_hours": None,
                    "ready_event_count": 0,
                    "draft_return_count": 0,
                }
            ],
        )

    def test_event_counts_read_the_latest_crawl_only(self) -> None:
        self._run_view_test(
            input_rows={
                # c2 is the later crawl of PR 1.
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(19, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=_utc(20, 2),
                        author_login="alice",
                        author_type="User",
                        created_at=_utc(5, 9),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 9),
                        interval_end_exclusive=None,
                    ),
                ],
                TIMELINE_ITEMS_ADDRESS: [
                    _timeline_item(
                        pr_number=1,
                        crawl_id="c2",
                        item_type="ReadyForReviewEvent",
                        occurred_at=_utc(5, 10),
                    ),
                    _timeline_item(
                        pr_number=1,
                        crawl_id="c2",
                        item_type="ConvertToDraftEvent",
                        occurred_at=_utc(5, 11),
                    ),
                    _timeline_item(
                        pr_number=1,
                        crawl_id="c2",
                        item_type="ReadyForReviewEvent",
                        occurred_at=_utc(5, 12),
                    ),
                    _timeline_item(
                        pr_number=1,
                        crawl_id="c2",
                        item_type="ConvertToDraftEvent",
                        occurred_at=_utc(5, 13),
                    ),
                    # Only in the older crawl, so not counted.
                    _timeline_item(
                        pr_number=1,
                        crawl_id="c1",
                        item_type="ConvertToDraftEvent",
                        occurred_at=_utc(5, 14),
                    ),
                ],
            },
            columns=["ready_event_count", "draft_return_count"],
            expected_result=[{"ready_event_count": 2, "draft_return_count": 2}],
        )

    def _run_feedback_test(
        self,
        *,
        intervals: list[dict],
        reviews: Sequence[dict] = (),
        issue_comments: Sequence[dict] = (),
        review_comments: Sequence[dict] = (),
        expected_result: list[dict],
    ) -> None:
        """Runs _run_view_test with _ALICE_PR as the only pull_requests row and
        checks _FEEDBACK_AND_PICKUP_COLUMNS.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [_ALICE_PR],
                _PR_STATE_INTERVALS_ADDRESS: intervals,
                REVIEWS_ADDRESS: list(reviews),
                ISSUE_COMMENTS_ADDRESS: list(issue_comments),
                REVIEW_COMMENTS_ADDRESS: list(review_comments),
            },
            columns=_FEEDBACK_AND_PICKUP_COLUMNS,
            expected_result=expected_result,
        )

    def test_pickup_ignores_feedback_in_draft_or_before_ready(self) -> None:
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="draft",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="ready",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 14),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="draft",
                    interval_start=_utc(5, 14),
                    interval_end_exclusive=_utc(5, 16),
                ),
                _interval(
                    pr_number=1,
                    interval_index=3,
                    pr_state="ready",
                    interval_start=_utc(5, 16),
                    interval_end_exclusive=None,
                ),
            ],
            # 11:00 is before the PR was first ready; 15:00 is in a later draft.
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 11),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i2",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 15),
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 17),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 17),
                    "first_feedback_login": "carol",
                    "first_feedback_kind": "review",
                    "pickup_hours": 3.0,
                    "pickup_business_hours": 3.0,
                }
            ],
        )

    def test_pickup_ignores_feedback_in_closed_interval(self) -> None:
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 11),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 11),
                    interval_end_exclusive=_utc(5, 13),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 13),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 12),
                ),
            ],
            expected_result=[_NO_FEEDBACK],
        )

    def test_pickup_counts_feedback_at_a_ready_start_and_not_at_a_ready_end(
        self,
    ) -> None:
        # Both PRs get a comment at 12:00. PR 1 becomes ready at 12:00, and PR 2
        # stops being ready at 12:00.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _ALICE_PR,
                    _pull_request(
                        pr_number=2,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(5, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="draft",
                        interval_start=_utc(5, 10),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="ready",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                    _interval(
                        pr_number=2,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(5, 10),
                        interval_end_exclusive=_utc(5, 12),
                    ),
                    _interval(
                        pr_number=2,
                        interval_index=1,
                        pr_state="draft",
                        interval_start=_utc(5, 12),
                        interval_end_exclusive=None,
                    ),
                ],
                ISSUE_COMMENTS_ADDRESS: [
                    _issue_comment(
                        pr_number=1,
                        crawl_id="c1",
                        comment_id="i1",
                        author_login=_BOB,
                        author_type="User",
                        created_at=_utc(5, 12),
                    ),
                    _issue_comment(
                        pr_number=2,
                        crawl_id="c1",
                        comment_id="i2",
                        author_login=_BOB,
                        author_type="User",
                        created_at=_utc(5, 12),
                    ),
                ],
            },
            columns=["pr_number", *_FEEDBACK_AND_PICKUP_COLUMNS],
            expected_result=[
                {
                    "pr_number": 1,
                    "first_feedback_at": _utc(5, 12),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 0.0,
                    "pickup_business_hours": 0.0,
                },
                {
                    "pr_number": 2,
                    "first_feedback_at": None,
                    "first_feedback_login": None,
                    "first_feedback_kind": None,
                    "pickup_hours": None,
                    "pickup_business_hours": None,
                },
            ],
        )

    def test_pickup_ignores_bots_helperbot_the_author_and_pending_reviews(
        self,
    ) -> None:
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="claude",
                    author_type="Bot",
                    state="COMMENTED",
                    submitted_at=_utc(5, 11),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login=_CAROL,
                    author_type="User",
                    state="PENDING",
                    submitted_at=None,
                ),
            ],
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login="helperbot-recidiviz",
                    author_type="User",
                    created_at=_utc(5, 11),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i2",
                    author_login=_ALICE,
                    author_type="User",
                    created_at=_utc(5, 11),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i3",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 13),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 13),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 3.0,
                    "pickup_business_hours": 3.0,
                }
            ],
        )

    def test_pickup_counts_a_deleted_reviewer_on_a_deleted_authors_pr(self) -> None:
        # GitHub reports a deleted account's login as null, and two null logins
        # are not known to be the same person.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=None,
                        author_type=None,
                        created_at=_utc(5, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [_READY_FROM_5_10],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=None,
                        author_type=None,
                        state="COMMENTED",
                        submitted_at=_utc(5, 11),
                    ),
                ],
            },
            columns=_FEEDBACK_AND_PICKUP_COLUMNS,
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 11),
                    "first_feedback_login": None,
                    "first_feedback_kind": "review",
                    "pickup_hours": 1.0,
                    "pickup_business_hours": 1.0,
                }
            ],
        )

    def test_pickup_counts_a_human_review_on_an_agent_pr(self) -> None:
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login="claude",
                        author_type="Bot",
                        created_at=_utc(5, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [_READY_FROM_5_10],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=_BOB,
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_utc(5, 11),
                    ),
                ],
            },
            columns=["author_kind", *_FEEDBACK_AND_PICKUP_COLUMNS],
            expected_result=[
                {
                    "author_kind": "agent",
                    "first_feedback_at": _utc(5, 11),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 1.0,
                    "pickup_business_hours": 1.0,
                }
            ],
        )

    def test_pickup_tie_goes_to_review_then_comments(self) -> None:
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 11),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login=_CAROL,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 11),
                ),
            ],
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_DAVE,
                    author_type="User",
                    created_at=_utc(5, 11),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 11),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 1.0,
                    "pickup_business_hours": 1.0,
                }
            ],
        )

    def test_review_counts_at_its_submission_not_its_inline_comments_drafting(
        self,
    ) -> None:
        """On GitHub every inline comment belongs to a review and reaches the PR
        author when that review is submitted, so the review row alone carries the
        feedback time even if the reviewer wrote an inline comment hours earlier.
        """
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10],
            # bob wrote an inline comment at 10:00 and submitted its review at
            # 12:00, so alice saw the feedback at 12:00.
            review_comments=[
                _review_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="rc1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 10),
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 12),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 2.0,
                    "pickup_business_hours": 2.0,
                }
            ],
        )

    def test_feedback_only_in_an_older_crawl_does_not_count(self) -> None:
        self._run_view_test(
            input_rows={
                # c2 is the later crawl of PR 1.
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(19, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(5, 10),
                    ),
                    _pull_request(
                        pr_number=1,
                        crawl_id="c2",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(5, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [_READY_FROM_5_10],
                # The 11:00 review and comment were deleted on GitHub before crawl c2.
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=_BOB,
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_utc(5, 11),
                    ),
                ],
                ISSUE_COMMENTS_ADDRESS: [
                    _issue_comment(
                        pr_number=1,
                        crawl_id="c1",
                        comment_id="i1",
                        author_login=_BOB,
                        author_type="User",
                        created_at=_utc(5, 11),
                    ),
                    _issue_comment(
                        pr_number=1,
                        crawl_id="c2",
                        comment_id="i2",
                        author_login=_CAROL,
                        author_type="User",
                        created_at=_utc(5, 13),
                    ),
                ],
            },
            columns=_FEEDBACK_AND_PICKUP_COLUMNS,
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 13),
                    "first_feedback_login": "carol",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 3.0,
                    "pickup_business_hours": 3.0,
                }
            ],
        )

    def test_orphan_comment_without_a_pull_request_row_does_not_count(self) -> None:
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10],
            # Crawl c9 failed after loading this comment and before loading its
            # pull_requests row.
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c9",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 11),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i2",
                    author_login=_CAROL,
                    author_type="User",
                    created_at=_utc(5, 13),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 13),
                    "first_feedback_login": "carol",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 3.0,
                    "pickup_business_hours": 3.0,
                }
            ],
        )

    def test_pickup_opened_ready(self) -> None:
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 12),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 2.0,
                    "pickup_business_hours": 2.0,
                }
            ],
        )

    def test_pickup_worked_example_stops_at_first_feedback(self) -> None:
        # Ready 10:00, comment 14:00, back to draft 16:00, ready next day 10:00,
        # comment 14:00. Only the first comment ends the wait.
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 16),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="draft",
                    interval_start=_utc(5, 16),
                    interval_end_exclusive=_utc(6, 10),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(6, 10),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 14),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i2",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(6, 14),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 14),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 4.0,
                    "pickup_business_hours": 4.0,
                }
            ],
        )

    def test_worked_example_from_timeline_events(self) -> None:
        """A PR opened ready at 10:00 on the 5th, went back to draft at 16:00 and
        was ready again at 10:00 on the 6th, with a comment at 14:00 on each day.
        The test builds it from raw timeline events through the real
        pr_latest_crawl and pr_state_intervals queries.
        """
        self.load_rows_into_table(
            address=PULL_REQUESTS_ADDRESS,
            data=[
                _pull_request(
                    pr_number=1,
                    crawl_id="c1",
                    crawled_at=_utc(20, 2),
                    author_login=_ALICE,
                    author_type="User",
                    created_at=_utc(5, 10),
                    is_draft=False,
                ),
            ],
        )
        self.load_rows_into_table(
            address=TIMELINE_ITEMS_ADDRESS,
            data=[
                _timeline_item(
                    pr_number=1,
                    crawl_id="c1",
                    item_type="ConvertToDraftEvent",
                    occurred_at=_utc(5, 16),
                ),
                _timeline_item(
                    pr_number=1,
                    crawl_id="c1",
                    item_type="ReadyForReviewEvent",
                    occurred_at=_utc(6, 10),
                ),
            ],
        )
        self.load_rows_into_table(
            address=ISSUE_COMMENTS_ADDRESS,
            data=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 14),
                ),
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i2",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(6, 14),
                ),
            ],
        )
        self._materialize(PR_LATEST_CRAWL_VIEW_BUILDER)
        self._materialize(PR_STATE_INTERVALS_VIEW_BUILDER)
        self.run_query_test(
            query_str=f"""
SELECT
    ready_at,
    ready_at_source,
    ready_event_count,
    draft_return_count,
    first_feedback_at,
    pickup_hours,
    pickup_business_hours
FROM ({PR_STAGE_TIMES_VIEW_BUILDER.build().view_query})
""",
            expected_result=[
                {
                    "ready_at": _utc(5, 10),
                    "ready_at_source": "opened_ready",
                    "ready_event_count": 1,
                    "draft_return_count": 1,
                    "first_feedback_at": _utc(5, 14),
                    "pickup_hours": 4.0,
                    "pickup_business_hours": 4.0,
                }
            ],
        )

    def test_pickup_skips_draft_time_before_feedback(self) -> None:
        # Opened as a draft, readied at 12:00, returned to draft 14:00 to 18:00,
        # readied again; feedback at 20:00 follows 2 + 2 hours of ready time.
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="draft",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="ready",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 14),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="draft",
                    interval_start=_utc(5, 14),
                    interval_end_exclusive=_utc(5, 18),
                ),
                _interval(
                    pr_number=1,
                    interval_index=3,
                    pr_state="ready",
                    interval_start=_utc(5, 18),
                    interval_end_exclusive=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 20),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 20),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 4.0,
                    "pickup_business_hours": 4.0,
                }
            ],
        )

    def test_pickup_skips_two_returns_to_draft(self) -> None:
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 11),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="draft",
                    interval_start=_utc(5, 11),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 13),
                ),
                _interval(
                    pr_number=1,
                    interval_index=3,
                    pr_state="draft",
                    interval_start=_utc(5, 13),
                    interval_end_exclusive=_utc(5, 15),
                ),
                _interval(
                    pr_number=1,
                    interval_index=4,
                    pr_state="ready",
                    interval_start=_utc(5, 15),
                    interval_end_exclusive=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="COMMENTED",
                    submitted_at=_utc(5, 16),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 16),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 3.0,
                    "pickup_business_hours": 3.0,
                }
            ],
        )

    def test_pickup_pauses_across_a_closed_interval(self) -> None:
        # One hour ready before the close and one hour ready after the reopen.
        self._run_feedback_test(
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 11),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 11),
                    interval_end_exclusive=_utc(5, 13),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 13),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[
                _issue_comment(
                    pr_number=1,
                    crawl_id="c1",
                    comment_id="i1",
                    author_login=_BOB,
                    author_type="User",
                    created_at=_utc(5, 14),
                ),
            ],
            expected_result=[
                {
                    "first_feedback_at": _utc(5, 14),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "issue_comment",
                    "pickup_hours": 2.0,
                    "pickup_business_hours": 2.0,
                }
            ],
        )

    def test_pickup_without_feedback_is_null(self) -> None:
        self._run_feedback_test(
            intervals=[_READY_FROM_5_10], expected_result=[_NO_FEEDBACK]
        )

    def test_pickup_business_hours_skip_the_weekend(self) -> None:
        # Ready Friday 14:00 Pacific, first review Monday 07:00 Pacific.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(9, 21),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(9, 21),
                        interval_end_exclusive=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=_BOB,
                        author_type="User",
                        state="COMMENTED",
                        submitted_at=_utc(12, 14),
                    ),
                ],
            },
            columns=_FEEDBACK_AND_PICKUP_COLUMNS,
            expected_result=[
                {
                    "first_feedback_at": _utc(12, 14),
                    "first_feedback_login": "bob",
                    "first_feedback_kind": "review",
                    "pickup_hours": 65.0,
                    "pickup_business_hours": 14.0,
                }
            ],
        )

    def _run_approval_test(
        self,
        *,
        merged_at: datetime | None,
        intervals: list[dict],
        issue_comments: Sequence[dict] = (),
        reviews: list[dict],
        columns: list[str],
        expected_result: list[dict],
    ) -> None:
        """Runs _run_view_test with _ALICE_PR, merged at merged_at, as the only
        pull_requests row.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [{**_ALICE_PR, "merged_at": merged_at}],
                _PR_STATE_INTERVALS_ADDRESS: intervals,
                ISSUE_COMMENTS_ADDRESS: list(issue_comments),
                REVIEWS_ADDRESS: reviews,
            },
            columns=columns,
            expected_result=expected_result,
        )

    def test_approval_as_first_feedback_and_merge(self) -> None:
        self._run_approval_test(
            merged_at=_utc(5, 15),
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 15),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 15),
                    interval_end_exclusive=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 11),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            columns=[
                "first_approval_at",
                "first_approval_login",
                "review_hours",
                "merge_hours",
                "cycle_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": _utc(5, 11),
                    "first_approval_login": "bob",
                    "review_hours": 0.0,
                    "merge_hours": 4.0,
                    "cycle_hours": 5.0,
                }
            ],
        )

    def test_approval_in_draft_before_feedback_is_ignored(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="draft",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="ready",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 11),
                ),
            ],
            columns=[
                "first_feedback_at",
                "first_approval_at",
                "review_hours",
                "merge_hours",
            ],
            expected_result=[
                {
                    "first_feedback_at": None,
                    "first_approval_at": None,
                    "review_hours": None,
                    "merge_hours": None,
                }
            ],
        )

    def test_merge_after_only_a_draft_approval_has_null_approval_and_a_cycle(
        self,
    ) -> None:
        """Bob's approval while the PR is a draft is the only feedback, so it does
        not count and the merge reads like a TBR merge.
        """
        self._run_approval_test(
            merged_at=_utc(5, 12, 5),
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="draft",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="ready",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 12, 5),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="closed",
                    interval_start=_utc(5, 12, 5),
                    interval_end_exclusive=None,
                ),
            ],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_BOB,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 11),
                ),
            ],
            columns=[
                "first_approval_at",
                "review_hours",
                "merge_hours",
                "cycle_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": None,
                    "review_hours": None,
                    "merge_hours": None,
                    # Five minutes ready, with the two draft hours before it not
                    # counted.
                    "cycle_hours": 0.08333333333333333,
                }
            ],
        )

    def test_approval_in_draft_after_feedback_counts(self) -> None:
        # One hour ready after the comment, then one hour in draft.
        self._run_approval_test(
            merged_at=None,
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="draft",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 13),
                ),
            ],
            columns=["first_approval_at", "first_approval_login", "review_hours"],
            expected_result=[
                {
                    "first_approval_at": _utc(5, 13),
                    "first_approval_login": "carol",
                    "review_hours": 2.0,
                }
            ],
        )

    def test_return_to_draft_after_feedback_counts_in_review_time(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="draft",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 14),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 14),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 15),
                ),
            ],
            columns=["first_approval_at", "review_hours"],
            expected_result=[{"first_approval_at": _utc(5, 15), "review_hours": 4.0}],
        )

    def test_close_and_reopen_during_review_pauses_the_clock(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 14),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 14),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 15),
                ),
            ],
            columns=["first_approval_at", "review_hours"],
            expected_result=[{"first_approval_at": _utc(5, 15), "review_hours": 2.0}],
        )

    def test_closed_interval_across_a_weekend_in_business_hours(self) -> None:
        # Pacific times: ready Fri 14:00, comment Fri 15:00, closed from Fri 16:00
        # to Sat 12:00, approved Mon 08:00. Review is 1 hour on Friday plus the
        # 44 hours from Sat 12:00 to Mon 08:00, of which 7 (Mon 01:00 to 08:00)
        # are outside the weekend window.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(9, 21),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(9, 21),
                        interval_end_exclusive=_utc(9, 23),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="closed",
                        interval_start=_utc(9, 23),
                        interval_end_exclusive=_utc(10, 19),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=2,
                        pr_state="ready",
                        interval_start=_utc(10, 19),
                        interval_end_exclusive=None,
                    ),
                ],
                ISSUE_COMMENTS_ADDRESS: [
                    _issue_comment(
                        pr_number=1,
                        crawl_id="c1",
                        comment_id="i1",
                        author_login=_BOB,
                        author_type="User",
                        created_at=_utc(9, 22),
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=_CAROL,
                        author_type="User",
                        state="APPROVED",
                        submitted_at=_utc(12, 15),
                    ),
                ],
            },
            columns=["review_hours", "review_business_hours"],
            expected_result=[{"review_hours": 45.0, "review_business_hours": 8.0}],
        )

    def test_author_approving_own_pr_is_ignored(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[_READY_FROM_5_10],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            # alice is the PR author.
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_ALICE,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 13),
                ),
            ],
            columns=["first_approval_at", "first_approval_login"],
            expected_result=[
                {"first_approval_at": _utc(5, 13), "first_approval_login": "carol"}
            ],
        )

    def test_approval_from_a_deleted_account_on_a_deleted_authors_pr_counts(
        self,
    ) -> None:
        # GitHub reports a deleted account's login as null, and two null logins
        # are not known to be the same person.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=None,
                        author_type=None,
                        created_at=_utc(5, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [_READY_FROM_5_10],
                ISSUE_COMMENTS_ADDRESS: [_BOB_COMMENT_AT_5_11],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=None,
                        author_type=None,
                        state="APPROVED",
                        submitted_at=_utc(5, 12),
                    ),
                ],
            },
            columns=["first_approval_at", "first_approval_login"],
            expected_result=[
                {"first_approval_at": _utc(5, 12), "first_approval_login": None}
            ],
        )

    def test_approval_at_merged_at_counts(self) -> None:
        self._run_approval_test(
            merged_at=_utc(5, 15),
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 15),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 15),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 15),
                ),
            ],
            columns=[
                "first_approval_at",
                "review_hours",
                "merge_hours",
                "cycle_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": _utc(5, 15),
                    "review_hours": 4.0,
                    "merge_hours": 0.0,
                    "cycle_hours": 5.0,
                }
            ],
        )

    def test_open_pr_with_approval_has_null_merge_and_cycle(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[_READY_FROM_5_10],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            columns=[
                "first_approval_at",
                "review_hours",
                "merge_hours",
                "cycle_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": _utc(5, 12),
                    "review_hours": 1.0,
                    "merge_hours": None,
                    "cycle_hours": None,
                }
            ],
        )

    def test_approvals_at_one_time_go_to_the_smaller_review_id(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[_READY_FROM_5_10],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            # Loaded r2 first to show the review_id, not the load order, decides.
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_DAVE,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            columns=["first_approval_at", "first_approval_login"],
            expected_result=[
                {"first_approval_at": _utc(5, 12), "first_approval_login": "dave"}
            ],
        )

    def test_approval_while_closed_after_feedback_counts(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=_utc(5, 14),
                ),
                _interval(
                    pr_number=1,
                    interval_index=2,
                    pr_state="ready",
                    interval_start=_utc(5, 14),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 13),
                ),
            ],
            columns=["first_approval_at", "review_hours"],
            expected_result=[{"first_approval_at": _utc(5, 13), "review_hours": 1.0}],
        )

    def test_merge_and_cycle_business_hours_skip_the_weekend(self) -> None:
        # Pacific times: opened ready Fri 12:00, approved Fri 14:00 and merged
        # Mon 03:00. Merge is Fri 14:00 to 22:00 plus Mon 01:00 to 03:00 outside
        # the weekend window, and cycle adds Fri 12:00 to 14:00.
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(9, 19),
                        merged_at=_utc(12, 10),
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [
                    _interval(
                        pr_number=1,
                        interval_index=0,
                        pr_state="ready",
                        interval_start=_utc(9, 19),
                        interval_end_exclusive=_utc(12, 10),
                    ),
                    _interval(
                        pr_number=1,
                        interval_index=1,
                        pr_state="closed",
                        interval_start=_utc(12, 10),
                        interval_end_exclusive=None,
                    ),
                ],
                REVIEWS_ADDRESS: [
                    _review(
                        pr_number=1,
                        crawl_id="c1",
                        review_id="r1",
                        author_login=_CAROL,
                        author_type="User",
                        state="APPROVED",
                        submitted_at=_utc(9, 21),
                    ),
                ],
            },
            columns=[
                "merge_hours",
                "merge_business_hours",
                "cycle_hours",
                "cycle_business_hours",
            ],
            expected_result=[
                {
                    "merge_hours": 61.0,
                    "merge_business_hours": 10.0,
                    "cycle_hours": 63.0,
                    "cycle_business_hours": 12.0,
                }
            ],
        )

    def test_dismissed_and_helperbot_approvals_are_ignored(self) -> None:
        self._run_approval_test(
            merged_at=None,
            intervals=[_READY_FROM_5_10],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="DISMISSED",
                    submitted_at=_utc(5, 12),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r2",
                    author_login="helperbot-recidiviz",
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r3",
                    author_login=_DAVE,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 14),
                ),
            ],
            columns=["first_approval_at", "first_approval_login", "review_hours"],
            expected_result=[
                {
                    "first_approval_at": _utc(5, 14),
                    "first_approval_login": "dave",
                    "review_hours": 3.0,
                }
            ],
        )

    def test_merge_without_human_approval(self) -> None:
        self._run_approval_test(
            merged_at=_utc(5, 16),
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 16),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 16),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login="helperbot-recidiviz",
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 12),
                ),
            ],
            columns=[
                "first_approval_at",
                "review_hours",
                "merge_hours",
                "cycle_hours",
                "cycle_business_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": None,
                    "review_hours": None,
                    "merge_hours": None,
                    "cycle_hours": 6.0,
                    "cycle_business_hours": 6.0,
                }
            ],
        )

    def test_approval_after_the_merge_is_ignored(self) -> None:
        # A TBR merge at 12:00 whose only human approval came an hour later.
        self._run_approval_test(
            merged_at=_utc(5, 12),
            intervals=[
                _interval(
                    pr_number=1,
                    interval_index=0,
                    pr_state="ready",
                    interval_start=_utc(5, 10),
                    interval_end_exclusive=_utc(5, 12),
                ),
                _interval(
                    pr_number=1,
                    interval_index=1,
                    pr_state="closed",
                    interval_start=_utc(5, 12),
                    interval_end_exclusive=None,
                ),
            ],
            issue_comments=[_BOB_COMMENT_AT_5_11],
            reviews=[
                _review(
                    pr_number=1,
                    crawl_id="c1",
                    review_id="r1",
                    author_login=_CAROL,
                    author_type="User",
                    state="APPROVED",
                    submitted_at=_utc(5, 13),
                ),
            ],
            columns=[
                "first_approval_at",
                "first_approval_login",
                "review_hours",
                "merge_hours",
                "cycle_hours",
            ],
            expected_result=[
                {
                    "first_approval_at": None,
                    "first_approval_login": None,
                    "review_hours": None,
                    "merge_hours": None,
                    "cycle_hours": 2.0,
                }
            ],
        )

    def _run_branch_create_test(
        self,
        *,
        head_ref_name: str,
        is_cross_repository: bool,
        archive_events: list[dict],
        expected_branch_created_at: datetime | None,
    ) -> None:
        """Runs the view over one PR opened at 5th 10:00 UTC and ready from then, with
        the given head branch and archive events, and checks branch_created_at.
        """
        self._run_view_test(
            input_rows={
                PULL_REQUESTS_ADDRESS: [
                    _pull_request(
                        pr_number=1,
                        crawl_id="c1",
                        crawled_at=_utc(20, 2),
                        author_login=_ALICE,
                        author_type="User",
                        created_at=_utc(5, 10),
                        head_ref_name=head_ref_name,
                        is_cross_repository=is_cross_repository,
                    ),
                ],
                _PR_STATE_INTERVALS_ADDRESS: [_READY_FROM_5_10],
                GITHUB_EVENTS_ARCHIVE_ADDRESS: archive_events,
            },
            columns=["branch_created_at"],
            expected_result=[{"branch_created_at": expected_branch_created_at}],
        )

    def test_branch_created_at_picks_the_latest_create_before_the_pr(self) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                # An earlier PR used the same branch name.
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(1, 8),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                # The branch this PR was opened from.
                _archive_event(
                    delivery_id="d2",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 8),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                # Created again after the PR opened.
                _archive_event(
                    delivery_id="d3",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 11),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                # A tag with the same name.
                _archive_event(
                    delivery_id="d4",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 9),
                    webhook_payload={"ref_type": "tag", "ref": "alice/fix-typo"},
                ),
                # Another branch.
                _archive_event(
                    delivery_id="d5",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 9),
                    webhook_payload={"ref_type": "branch", "ref": "bob/other"},
                ),
                # The same name in another repo.
                _archive_event(
                    delivery_id="d6",
                    repository_full_name="Recidiviz/looker",
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 9),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                # A push to the branch, not a create.
                _archive_event(
                    delivery_id="d7",
                    repository_full_name=_REPO,
                    github_event_type="push",
                    event_timestamp_ts=_utc(5, 9),
                    webhook_payload={"ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=_utc(5, 8),
        )

    def test_branch_created_at_finds_a_create_delivered_just_after_the_pr(
        self,
    ) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 10, 2),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=_utc(5, 10, 2),
        )

    def test_branch_created_at_prefers_a_create_before_the_pr_to_one_just_after(
        self,
    ) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                # The branch this PR was opened from.
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 8),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                # The branch deleted and created again just after the PR opened.
                _archive_event(
                    delivery_id="d2",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 10, 3),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=_utc(5, 8),
        )

    def test_branch_created_at_with_two_creates_at_one_time_is_one_row(self) -> None:
        # Two deliveries of one create event; the view still has one row for the PR.
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                _archive_event(
                    delivery_id="d2",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 8),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 8),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=_utc(5, 8),
        )

    def test_branch_created_at_finds_a_create_delivered_at_the_lag_limit(
        self,
    ) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 10, 5),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=_utc(5, 10, 5),
        )

    def test_branch_created_at_ignores_a_create_delivered_long_after_the_pr(
        self,
    ) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(5, 10, 10),
                    webhook_payload={"ref_type": "branch", "ref": "alice/fix-typo"},
                ),
            ],
            expected_branch_created_at=None,
        )

    def test_branch_created_at_is_null_without_a_create_event(self) -> None:
        self._run_branch_create_test(
            head_ref_name="alice/fix-typo",
            is_cross_repository=False,
            archive_events=[],
            expected_branch_created_at=None,
        )

    def test_branch_created_at_is_null_for_a_fork(self) -> None:
        # The create event is for a same-named branch in this repo, not the fork's.
        self._run_branch_create_test(
            head_ref_name="main",
            is_cross_repository=True,
            archive_events=[
                _archive_event(
                    delivery_id="d1",
                    repository_full_name=_REPO,
                    github_event_type="create",
                    event_timestamp_ts=_utc(1, 8),
                    webhook_payload={"ref_type": "branch", "ref": "main"},
                ),
            ],
            expected_branch_created_at=None,
        )
