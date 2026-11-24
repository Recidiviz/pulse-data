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
from typing import Any

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.github.metrics.tables import (
    COMMITS_ADDRESS,
    PULL_REQUESTS_ADDRESS,
    TIMELINE_ITEMS_ADDRESS,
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
