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
"""Tests for the US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.serving_for_art_qualifying_offense import (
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


class ServingForArtQualifyingOffenseTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE criterion view"""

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
                bigquery.SchemaField("is_violent_uniform", "BOOLEAN"),
                bigquery.SchemaField("is_sex_offense", "BOOLEAN"),
                bigquery.SchemaField("uccs_description_uniform", "STRING"),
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

    def _run_criterion_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY person_id, start_date
            """,
            expected_result=expected_result,
        )

    def test_violent_offense_meets_criterion(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-905",
                    "is_violent_uniform": True,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Aggravated Assault",
                },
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
                    "reason": '{"art_qualifying_offense_statutes":["I18-905"]}',
                    "reason_v2": {"art_qualifying_offense_statutes": ["I18-905"]},
                },
            ]
        )

    def test_sex_offense_does_not_meet_criterion(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-6101",
                    "is_violent_uniform": True,
                    "is_sex_offense": True,
                    "uccs_description_uniform": "Rape",
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_violent_offense_with_no_statute_meets_criterion(self) -> None:
        """Idaho leaves is_sex_offense NULL when a charge has no statute."""
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": None,
                    "is_violent_uniform": True,
                    "is_sex_offense": None,
                    "uccs_description_uniform": "Aggravated Assault",
                },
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
                    "reason": '{"art_qualifying_offense_statutes":null}',
                    "reason_v2": {"art_qualifying_offense_statutes": None},
                },
            ]
        )

    def test_vehicular_manslaughter_does_not_meet_criterion(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-4006(3)(B)",
                    "is_violent_uniform": True,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Vehicular Manslaughter",
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_offense_not_violent_in_uniform_categories_does_not_meet_criterion(
        self,
    ) -> None:
        # Person 2's uniform violent flag is NULL, which counts as not violent.
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [2],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-1401",
                    "is_violent_uniform": False,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Burglary",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "sentence_id": 2,
                    "statute": "I18-1401",
                    "is_violent_uniform": None,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Burglary",
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_qualifying_and_excluded_offenses_together_meet_criterion(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-905",
                    "is_violent_uniform": True,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Aggravated Assault",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-6101",
                    "is_violent_uniform": True,
                    "is_sex_offense": True,
                    "uccs_description_uniform": "Rape",
                },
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
                    "reason": '{"art_qualifying_offense_statutes":["I18-905"]}',
                    "reason_v2": {"art_qualifying_offense_statutes": ["I18-905"]},
                },
            ]
        )

    def test_sentences_served_on_supervision_are_ignored(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-905",
                    "is_violent_uniform": True,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Aggravated Assault",
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "SUPERVISION",
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_other_states_are_ignored(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [1],
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-905",
                    "is_violent_uniform": True,
                    "is_sex_offense": False,
                    "uccs_description_uniform": "Aggravated Assault",
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])
