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
"""Tests for the eng_metrics.pr_latest_crawl view."""
from datetime import datetime, timezone

from recidiviz.github.metrics.tables import PULL_REQUESTS_ADDRESS
from recidiviz.monitoring.eng_metrics.pr_latest_crawl import (
    PR_LATEST_CRAWL_VIEW_BUILDER,
)
from recidiviz.source_tables.yaml_managed.collect_yaml_managed_source_table_configs import (
    build_source_table_repository_for_yaml_managed_tables,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_REPO = "Recidiviz/pulse-data"
_OUTSIDE_REPO = "Recidiviz/some-fork"


def _utc(day: int, hour: int) -> datetime:
    return datetime(2026, 10, day, hour, tzinfo=timezone.utc)


def _pr_row(repo: str, pr_number: int, crawl_id: str, crawled_at: datetime) -> dict:
    """Returns a pull_requests row with the columns the view reads.

    The row also fills the required pr_id column, which the view does not read.
    """
    return {
        "repository_full_name": repo,
        "pr_number": pr_number,
        "crawl_id": crawl_id,
        "crawled_at": crawled_at.isoformat(),
        "pr_id": f"{repo}#{pr_number}",
    }


class PrLatestCrawlViewTest(BigQueryEmulatorTestCase):
    """Tests for PR_LATEST_CRAWL_VIEW_BUILDER."""

    def setUp(self) -> None:
        super().setUp()
        repository = build_source_table_repository_for_yaml_managed_tables(
            project_id=None
        )
        self.create_mock_table(
            address=PULL_REQUESTS_ADDRESS,
            schema=repository.get_config(PULL_REQUESTS_ADDRESS).schema_fields,
        )

    def _run_view_test(self, rows: list[dict], expected_result: list[dict]) -> None:
        self.load_rows_into_table(address=PULL_REQUESTS_ADDRESS, data=rows)
        view_query = PR_LATEST_CRAWL_VIEW_BUILDER.build().view_query
        self.run_query_test(
            query_str=f"""
SELECT repository_full_name, pr_number, crawl_id, crawled_at
FROM ({view_query})
ORDER BY repository_full_name, pr_number
""",
            expected_result=expected_result,
        )

    def test_later_crawl_wins(self) -> None:
        self._run_view_test(
            rows=[
                _pr_row(_REPO, 1, "c1", _utc(1, 2)),
                _pr_row(_REPO, 1, "c2", _utc(2, 2)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c2",
                    "crawled_at": _utc(2, 2),
                }
            ],
        )

    def test_equal_crawled_at_smaller_crawl_id_wins(self) -> None:
        self._run_view_test(
            rows=[
                _pr_row(_REPO, 1, "c2", _utc(1, 2)),
                _pr_row(_REPO, 1, "c1", _utc(1, 2)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c1",
                    "crawled_at": _utc(1, 2),
                }
            ],
        )

    def test_repo_outside_allowlist_is_absent(self) -> None:
        self._run_view_test(
            rows=[
                _pr_row(_REPO, 1, "c1", _utc(1, 2)),
                _pr_row(_OUTSIDE_REPO, 7, "c1", _utc(1, 2)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c1",
                    "crawled_at": _utc(1, 2),
                }
            ],
        )

    def test_two_prs_give_two_rows(self) -> None:
        self._run_view_test(
            rows=[
                _pr_row(_REPO, 1, "c1", _utc(1, 2)),
                _pr_row(_REPO, 2, "c1", _utc(1, 2)),
                _pr_row(_REPO, 2, "c2", _utc(2, 2)),
            ],
            expected_result=[
                {
                    "repository_full_name": _REPO,
                    "pr_number": 1,
                    "crawl_id": "c1",
                    "crawled_at": _utc(1, 2),
                },
                {
                    "repository_full_name": _REPO,
                    "pr_number": 2,
                    "crawl_id": "c2",
                    "crawled_at": _utc(2, 2),
                },
            ],
        )
