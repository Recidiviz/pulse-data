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
"""Tests for the US_IX_STATIC_99R_SCORE_AT_LEAST_4 criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.static_99r_score_at_least_4 import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_ASSESSMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_assessment"
)


class Static99rScoreAtLeast4Test(BigQueryEmulatorTestCase):
    """Tests for the US_IX_STATIC_99R_SCORE_AT_LEAST_4 criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            _STATE_ASSESSMENT_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("assessment_date", "DATE"),
                bigquery.SchemaField("assessment_type", "STRING"),
                bigquery.SchemaField("assessment_score", "INTEGER"),
            ],
        )

    def _load_assessments(
        self,
        rows: list[tuple[int, date | None, int | None]],
        assessment_type: str = "STATIC_99",
    ) -> None:
        """Loads Idaho assessments, each given as (person_id, assessment_date,
        assessment_score)."""
        self.load_rows_into_table(
            _STATE_ASSESSMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "assessment_date": assessment_date,
                    "assessment_type": assessment_type,
                    "assessment_score": assessment_score,
                }
                for person_id, assessment_date, assessment_score in rows
            ],
        )

    def _run_criterion_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY person_id, start_date
            """,
            expected_result=expected_result,
        )

    @staticmethod
    def _expected_row(
        *,
        person_id: int,
        start_date: date,
        end_date: date | None,
        meets_criteria: bool,
        score: int,
    ) -> dict:
        return {
            "state_code": "US_IX",
            "person_id": person_id,
            "start_date": start_date,
            "end_date": end_date,
            "meets_criteria": meets_criteria,
            "reason": (
                f'{{"static_99r_score":{score},'
                f'"static_99r_assessment_date":"{start_date.isoformat()}"}}'
            ),
            "reason_v2": {
                "static_99r_score": score,
                "static_99r_assessment_date": start_date.isoformat(),
            },
        }

    def test_score_of_4_meets_criterion_and_3_does_not(self) -> None:
        self._load_assessments([(1, date(2025, 1, 10), 4), (2, date(2025, 1, 10), 3)])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=True,
                    score=4,
                ),
                self._expected_row(
                    person_id=2,
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=False,
                    score=3,
                ),
            ]
        )

    def test_new_score_replaces_the_old_one(self) -> None:
        self._load_assessments([(1, date(2023, 6, 12), 5), (1, date(2025, 2, 20), 3)])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2023, 6, 12),
                    end_date=date(2025, 2, 20),
                    meets_criteria=True,
                    score=5,
                ),
                self._expected_row(
                    person_id=1,
                    start_date=date(2025, 2, 20),
                    end_date=None,
                    meets_criteria=False,
                    score=3,
                ),
            ]
        )

    def test_unscored_assessment_does_not_replace_the_last_score(self) -> None:
        self._load_assessments(
            [(1, date(2023, 6, 12), 5), (1, date(2025, 2, 20), None)]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2023, 6, 12),
                    end_date=None,
                    meets_criteria=True,
                    score=5,
                ),
            ]
        )

    def test_assessment_without_a_date_is_ignored(self) -> None:
        self._load_assessments([(1, date(2023, 6, 12), 5), (1, None, 2)])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2023, 6, 12),
                    end_date=None,
                    meets_criteria=True,
                    score=5,
                ),
            ]
        )

    def test_conflicting_same_day_scores_use_the_higher_score(self) -> None:
        self._load_assessments([(1, date(2025, 1, 10), 3), (1, date(2025, 1, 10), 6)])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2025, 1, 10),
                    end_date=None,
                    meets_criteria=True,
                    score=6,
                ),
            ]
        )

    def test_other_assessment_types_are_ignored(self) -> None:
        self._load_assessments([(1, date(2025, 1, 10), 30)], assessment_type="LSIR")
        self._run_criterion_query_test(expected_result=[])
