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
"""Tests for the US_IX_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.serving_for_drug_or_alcohol_offense import (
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


class ServingForDrugOrAlcoholOffenseTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE criterion view"""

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
                bigquery.SchemaField("is_drug", "BOOLEAN"),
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

    def test_serving_for_a_drug_offense_meets_criterion(self) -> None:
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
                    "statute": "I37-2732(C)(1)",
                    "is_drug": True,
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
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I37-2732(C)(1)"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I37-2732(C)(1)"],
                    },
                },
            ]
        )

    def test_serving_for_each_alcohol_offense_statute_meets_criterion(self) -> None:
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
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [3],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [4],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [5],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 6,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [6],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 7,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [7],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 8,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [8],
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
                    "statute": "I18-8004 {M}",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "sentence_id": 2,
                    "statute": "I18-8005(6)F",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "sentence_id": 3,
                    "statute": "I18-8006 {F}",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "sentence_id": 4,
                    "statute": "I18-4006(3)(B)",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "sentence_id": 5,
                    "statute": "I18-1501(3) {F}",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 6,
                    "sentence_id": 6,
                    "statute": "I18-3302B",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 7,
                    "sentence_id": 7,
                    "statute": "I67-7034",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 8,
                    "sentence_id": 8,
                    "statute": "I67-7035",
                    "is_drug": False,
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
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 6,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 7,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 8,
                    "start_date": date(2024, 3, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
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
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-8004 {M}"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-8004 {M}"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-8005(6)F"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-8005(6)F"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-8006 {F}"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-8006 {F}"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-4006(3)(B)"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-4006(3)(B)"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-1501(3) {F}"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-1501(3) {F}"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 6,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-3302B"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-3302B"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 7,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I67-7034"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I67-7034"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 8,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I67-7035"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I67-7035"],
                    },
                },
            ]
        )

    def test_serving_for_neither_does_not_meet_criterion(self) -> None:
        # Each statute shares a prefix with an alcohol offense statute: driving without
        # privileges, refusing a chemical test, vehicular manslaughter with gross
        # negligence, injury to a child, and a minor possessing a weapon.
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
                    "statute": "I18-8001 {F}",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-8002",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-4006(3)(A)",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-1501(1) {F}",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 1,
                    "statute": "I18-3302F {F}",
                    "is_drug": False,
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
        self._run_criterion_query_test(expected_result=[])

    def test_overlapping_drug_and_dui_sentences_split_spans(self) -> None:
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 18),
                    "end_date_exclusive": date(2025, 6, 2),
                    "sentence_id_array": [1],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 6, 2),
                    "end_date_exclusive": date(2026, 3, 18),
                    "sentence_id_array": [1, 2],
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
                    "statute": "I18-8004",
                    "is_drug": False,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "sentence_id": 2,
                    "statute": "I37-2732(C)(1)",
                    "is_drug": True,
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
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 18),
                    "end_date": date(2025, 6, 2),
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-8004"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": ["I18-8004"],
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 6, 2),
                    "end_date": date(2026, 3, 18),
                    "meets_criteria": True,
                    "reason": '{"drug_or_alcohol_offense_statutes":["I18-8004","I37-2732(C)(1)"]}',
                    "reason_v2": {
                        "drug_or_alcohol_offense_statutes": [
                            "I18-8004",
                            "I37-2732(C)(1)",
                        ],
                    },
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
                    "statute": "I37-2732(C)(1)",
                    "is_drug": True,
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
                    "statute": "I37-2732(C)(1)",
                    "is_drug": True,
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
