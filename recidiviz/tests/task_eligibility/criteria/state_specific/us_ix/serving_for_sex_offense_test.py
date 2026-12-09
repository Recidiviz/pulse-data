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
"""Tests for the US_IX_SERVING_FOR_SEX_OFFENSE criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.serving_for_sex_offense import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS = BigQueryAddress(
    dataset_id="sentence_sessions",
    table_id="overlapping_sentence_serving_periods_materialized",
)
_SENTENCES_AND_CHARGES_ADDRESS = BigQueryAddress(
    dataset_id="sentence_sessions", table_id="sentences_and_charges_materialized"
)
_COMPARTMENT_SESSIONS_ADDRESS = BigQueryAddress(
    dataset_id="sessions", table_id="compartment_sessions_materialized"
)


class ServingForSexOffenseTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_SERVING_FOR_SEX_OFFENSE criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.assertSetEqual(
            {
                _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
                _SENTENCES_AND_CHARGES_ADDRESS,
                _COMPARTMENT_SESSIONS_ADDRESS,
            },
            VIEW_BUILDER.build().parent_tables,
        )
        self.create_mock_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date_exclusive", "DATE"),
                bigquery.SchemaField("sentence_id_array", "INTEGER", mode="REPEATED"),
            ],
        )
        self.create_mock_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("sentence_id", "INTEGER"),
                bigquery.SchemaField("statute", "STRING"),
                bigquery.SchemaField("is_sex_offense", "BOOLEAN"),
            ],
        )
        self.create_mock_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date_exclusive", "DATE"),
                bigquery.SchemaField("compartment_level_1", "STRING"),
            ],
        )

    def _load_person(
        self,
        *,
        state_code: str = "US_IX",
        compartment_level_1: str = "INCARCERATION",
        serving_periods: list[tuple[date, date | None, list[int]]],
        charges: list[tuple[int, str, bool]],
    ) -> None:
        """Loads one compartment session from 2024-05-01 for person 1, their
        sentence serving periods as (start_date, end_date_exclusive, sentence_ids),
        and their charges as (sentence_id, statute, is_sex_offense)."""
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": state_code,
                    "person_id": 1,
                    "start_date": date(2024, 5, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": compartment_level_1,
                },
            ],
        )
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": state_code,
                    "person_id": 1,
                    "start_date": start_date,
                    "end_date_exclusive": end_date_exclusive,
                    "sentence_id_array": sentence_ids,
                }
                for start_date, end_date_exclusive, sentence_ids in serving_periods
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": state_code,
                    "person_id": 1,
                    "sentence_id": sentence_id,
                    "statute": statute,
                    "is_sex_offense": is_sex_offense,
                }
                for sentence_id, statute, is_sex_offense in charges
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

    def test_serving_for_sex_offenses_meets_criterion(self) -> None:
        """The reasons list each distinct sex offense statute once, sorted, and leave
        out the drug offense."""
        self._load_person(
            serving_periods=[(date(2025, 1, 10), None, [1, 2, 3])],
            charges=[
                (1, "I18-6101", True),
                (2, "I18-1508", True),
                (2, "I18-1508", True),
                (3, "I37-2732(C)(1)", False),
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"sex_offense_statutes":["I18-1508","I18-6101"]}',
                    "reason_v2": {"sex_offense_statutes": ["I18-1508", "I18-6101"]},
                },
            ]
        )

    def test_span_ends_when_the_sex_offense_sentence_ends(self) -> None:
        self._load_person(
            serving_periods=[
                (date(2025, 1, 10), date(2026, 3, 1), [1, 2]),
                (date(2026, 3, 1), None, [2]),
            ],
            charges=[(1, "I18-1508", True), (2, "I37-2732(C)(1)", False)],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2026, 3, 1),
                    "meets_criteria": True,
                    "reason": '{"sex_offense_statutes":["I18-1508"]}',
                    "reason_v2": {"sex_offense_statutes": ["I18-1508"]},
                },
            ]
        )

    def test_serving_only_for_other_offenses_does_not_meet_criterion(self) -> None:
        self._load_person(
            serving_periods=[(date(2025, 1, 10), None, [1])],
            charges=[(1, "I37-2732(C)(1)", False)],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_sentences_served_on_supervision_are_ignored(self) -> None:
        self._load_person(
            compartment_level_1="SUPERVISION",
            serving_periods=[(date(2025, 1, 10), None, [1])],
            charges=[(1, "I18-1508", True)],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_other_states_are_ignored(self) -> None:
        self._load_person(
            state_code="US_XX",
            serving_periods=[(date(2025, 1, 10), None, [1])],
            charges=[(1, "I18-1508", True)],
        )
        self._run_criterion_query_test(expected_result=[])
