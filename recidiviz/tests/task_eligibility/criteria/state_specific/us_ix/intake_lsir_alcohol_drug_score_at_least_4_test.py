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
"""Tests for the US_IX_INTAKE_LSIR_ALCOHOL_DRUG_SCORE_AT_LEAST_4 criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.calculator.query.state.views.sessions.assessment_lsir_responses import (
    ASSESSMENT_LSIR_RESPONSES_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.assessment_score_sessions import (
    ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix.intake_lsir_alcohol_drug_score_at_least_4 import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)


class IntakeLsirAlcoholDrugScoreAtLeast4Test(BigQueryEmulatorTestCase):
    """Tests for the US_IX_INTAKE_LSIR_ALCOHOL_DRUG_SCORE_AT_LEAST_4 criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date_exclusive", "DATE"),
                bigquery.SchemaField("compartment_level_1", "STRING"),
            ],
        )
        self.create_mock_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("assessment_id", "INTEGER"),
                bigquery.SchemaField("assessment_date", "DATE"),
                bigquery.SchemaField("score_end_date_exclusive", "DATE"),
                bigquery.SchemaField("assessment_type", "STRING"),
                bigquery.SchemaField("assessment_class", "STRING"),
                bigquery.SchemaField("assessment_score", "INTEGER"),
            ],
        )
        self.create_mock_table(
            ASSESSMENT_LSIR_RESPONSES_VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("assessment_id", "INTEGER"),
                bigquery.SchemaField("assessment_date", "DATE"),
                bigquery.SchemaField("alcohol_drug_total", "INTEGER"),
            ],
        )

    def _load_incarceration(self, *, person_id: int, start_date: date) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": start_date,
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )

    def _load_lsirs(
        self, *, person_id: int, lsirs: list[tuple[int, date, date | None]]
    ) -> None:
        """Loads LSI-Rs with a total score of 30, each given as (assessment_id,
        assessment_date, score_end_date_exclusive)."""
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "assessment_id": assessment_id,
                    "assessment_date": assessment_date,
                    "score_end_date_exclusive": score_end_date_exclusive,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 30,
                }
                for assessment_id, assessment_date, score_end_date_exclusive in lsirs
            ],
        )

    def _load_responses(self, rows: list[dict]) -> None:
        self.load_rows_into_table(
            ASSESSMENT_LSIR_RESPONSES_VIEW_BUILDER.table_for_query, rows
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
        meets_criteria: bool,
        alcohol_drug_score: int | None,
        lsir_assessment_date: str | None,
    ) -> dict:
        reason = {
            "alcohol_drug_score": alcohol_drug_score,
            "lsir_assessment_date": lsir_assessment_date,
        }
        score_json = "null" if alcohol_drug_score is None else str(alcohol_drug_score)
        date_json = (
            "null" if lsir_assessment_date is None else f'"{lsir_assessment_date}"'
        )
        return {
            "state_code": "US_IX",
            "person_id": person_id,
            "start_date": start_date,
            "end_date": None,
            "meets_criteria": meets_criteria,
            "reason": f'{{"alcohol_drug_score":{score_json},"lsir_assessment_date":{date_json}}}',
            "reason_v2": reason,
        }

    def test_score_of_4_meets_criterion_and_3_does_not(self) -> None:
        for person_id in (1, 2):
            self._load_incarceration(person_id=person_id, start_date=date(2026, 1, 1))
            self._load_lsirs(
                person_id=person_id, lsirs=[(person_id * 100, date(2026, 1, 10), None)]
            )
        self._load_responses(
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 100,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 4,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "assessment_id": 200,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 3,
                },
            ]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=True,
                    alcohol_drug_score=4,
                    lsir_assessment_date="2026-01-10",
                ),
                self._expected_row(
                    person_id=2,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=3,
                    lsir_assessment_date="2026-01-10",
                ),
            ]
        )

    def test_lsir_after_intake_does_not_change_criterion(self) -> None:
        """The 2025-03-01 LSI-R is in effect 90 days after the 2025-01-15 admission,
        so its score of 5 counts, and the later score of 2 doesn't."""
        self._load_incarceration(person_id=1, start_date=date(2025, 1, 15))
        self._load_lsirs(
            person_id=1,
            lsirs=[
                (101, date(2025, 3, 1), date(2026, 2, 1)),
                (102, date(2026, 2, 1), None),
            ],
        )
        self._load_responses(
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 101,
                    "assessment_date": date(2025, 3, 1),
                    "alcohol_drug_total": 5,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 102,
                    "assessment_date": date(2026, 2, 1),
                    "alcohol_drug_total": 2,
                },
            ]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2025, 1, 15),
                    meets_criteria=True,
                    alcohol_drug_score=5,
                    lsir_assessment_date="2025-03-01",
                ),
            ]
        )

    def test_score_above_9_counts_as_unknown(self) -> None:
        self._load_incarceration(person_id=1, start_date=date(2026, 1, 1))
        self._load_lsirs(person_id=1, lsirs=[(101, date(2026, 1, 10), None)])
        self._load_responses(
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 101,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 38,
                },
            ]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=None,
                    lsir_assessment_date="2026-01-10",
                ),
            ]
        )

    def test_same_day_lsirs_use_the_score_sessions_lsir(self) -> None:
        """assessment_score_sessions keeps LSI-R 102 of the two on 2026-01-10, so
        its alcohol/drug score of 2 counts, even though LSI-R 101 scored 6."""
        self._load_incarceration(person_id=1, start_date=date(2026, 1, 1))
        self._load_lsirs(person_id=1, lsirs=[(102, date(2026, 1, 10), None)])
        self._load_responses(
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 101,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 6,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 102,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 2,
                },
            ]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=2,
                    lsir_assessment_date="2026-01-10",
                ),
            ]
        )

    def test_lsir_without_responses_does_not_meet_criterion(self) -> None:
        self._load_incarceration(person_id=1, start_date=date(2026, 1, 1))
        self._load_lsirs(person_id=1, lsirs=[(101, date(2026, 1, 10), None)])
        self._load_responses([])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=None,
                    lsir_assessment_date="2026-01-10",
                ),
            ]
        )

    def test_no_intake_lsir_does_not_meet_criterion(self) -> None:
        self._load_incarceration(person_id=1, start_date=date(2026, 1, 1))
        self._load_lsirs(person_id=1, lsirs=[])
        self._load_responses([])
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=None,
                    lsir_assessment_date=None,
                ),
            ]
        )

    def test_responses_from_another_state_are_ignored(self) -> None:
        self._load_incarceration(person_id=1, start_date=date(2026, 1, 1))
        self._load_lsirs(person_id=1, lsirs=[(101, date(2026, 1, 10), None)])
        self._load_responses(
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "assessment_id": 101,
                    "assessment_date": date(2026, 1, 10),
                    "alcohol_drug_total": 6,
                },
            ]
        )
        self._run_criterion_query_test(
            expected_result=[
                self._expected_row(
                    person_id=1,
                    start_date=date(2026, 1, 1),
                    meets_criteria=False,
                    alcohol_drug_score=None,
                    lsir_assessment_date="2026-01-10",
                ),
            ]
        )
