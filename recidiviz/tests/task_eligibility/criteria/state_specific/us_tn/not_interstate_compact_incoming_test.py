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
"""Tests for the US_TN_NOT_INTERSTATE_COMPACT_INCOMING criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_tn.not_interstate_compact_incoming import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_SUPERVISION_PERIOD_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_supervision_period"
)
_SENTENCES_AND_CHARGES_ADDRESS = BigQueryAddress(
    dataset_id="sentence_sessions", table_id="sentences_and_charges_materialized"
)
_SENTENCE_SERVING_PERIOD_ADDRESS = BigQueryAddress(
    dataset_id="sentence_sessions", table_id="sentence_serving_period_materialized"
)


class NotInterstateCompactIncomingTest(BigQueryEmulatorTestCase):
    """Tests for the US_TN_NOT_INTERSTATE_COMPACT_INCOMING criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.assertSetEqual(
            {
                _SUPERVISION_PERIOD_ADDRESS,
                _SENTENCES_AND_CHARGES_ADDRESS,
                _SENTENCE_SERVING_PERIOD_ADDRESS,
            },
            VIEW_BUILDER.build().parent_tables,
        )
        self.create_mock_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("termination_date", "DATE"),
                bigquery.SchemaField("supervision_type_raw_text", "STRING"),
            ],
        )
        self.create_mock_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("sentence_id", "INTEGER"),
                bigquery.SchemaField("sentence_metadata", "STRING"),
            ],
        )
        self.create_mock_table(
            _SENTENCE_SERVING_PERIOD_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("sentence_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date_exclusive", "DATE"),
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

    def test_supervision_period_ending_in_isc_is_ineligible(self) -> None:
        self.load_rows_into_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "termination_date": None,
                    "supervision_type_raw_text": "MEDIUM-PPO-ISC",
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "termination_date": None,
                    "supervision_type_raw_text": "MEDIUM-PPO-MIS",
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":["MEDIUM-PPO-ISC"]}',
                    "reason_v2": {"supervision_type_raw_text": ["MEDIUM-PPO-ISC"]},
                },
            ]
        )

    def test_tomis_2_0_interstate_compact_case_type_is_ineligible(self) -> None:
        self.load_rows_into_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2026, 11, 20),
                    "termination_date": None,
                    "supervision_type_raw_text": "MEDIUM|PROBATION|PROB_IC",
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "start_date": date(2026, 11, 20),
                    "termination_date": date(2027, 2, 1),
                    "supervision_type_raw_text": "LOW|PAROLE|PAROLE_IC",
                },
                {
                    "state_code": "US_TN",
                    "person_id": 3,
                    "start_date": date(2026, 11, 20),
                    "termination_date": None,
                    "supervision_type_raw_text": "MEDIUM|PROBATION|PROB_FEL",
                },
                {
                    "state_code": "US_TN",
                    "person_id": 4,
                    "start_date": date(2026, 11, 20),
                    "termination_date": None,
                    "supervision_type_raw_text": "INTAKE|PROBATION|NONE",
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2026, 11, 20),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":["MEDIUM|PROBATION|PROB_IC"]}',
                    "reason_v2": {
                        "supervision_type_raw_text": ["MEDIUM|PROBATION|PROB_IC"]
                    },
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "start_date": date(2026, 11, 20),
                    "end_date": date(2027, 2, 1),
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":["LOW|PAROLE|PAROLE_IC"]}',
                    "reason_v2": {
                        "supervision_type_raw_text": ["LOW|PAROLE|PAROLE_IC"]
                    },
                },
            ]
        )

    def test_serving_an_isc_sentence_is_ineligible(self) -> None:
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "sentence_metadata": '{"SENTENCE_SOURCE": "ISC"}',
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "sentence_id": 21,
                    "sentence_metadata": '{"SENTENCE_SOURCE": "SENTENCE"}',
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCE_SERVING_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "sentence_id": 21,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":null}',
                    "reason_v2": {"supervision_type_raw_text": None},
                },
            ]
        )

    def test_span_ends_when_the_isc_sentence_stops_serving(self) -> None:
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "sentence_metadata": '{"SENTENCE_SOURCE": "ISC"}',
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCE_SERVING_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": date(2026, 3, 1),
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2026, 3, 1),
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":null}',
                    "reason_v2": {"supervision_type_raw_text": None},
                },
            ]
        )

    def test_overlapping_isc_period_and_isc_sentence(self) -> None:
        """The raw text appears in the reason only while the -ISC period is open."""
        self.load_rows_into_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "termination_date": date(2025, 6, 1),
                    "supervision_type_raw_text": "MEDIUM-PPO-ISC",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "sentence_metadata": '{"SENTENCE_SOURCE": "ISC"}',
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCE_SERVING_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "sentence_id": 11,
                    "start_date": date(2025, 3, 1),
                    "end_date_exclusive": None,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 6, 1),
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":["MEDIUM-PPO-ISC"]}',
                    "reason_v2": {"supervision_type_raw_text": ["MEDIUM-PPO-ISC"]},
                },
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2025, 6, 1),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"supervision_type_raw_text":null}',
                    "reason_v2": {"supervision_type_raw_text": None},
                },
            ]
        )

    def test_other_states_are_ignored(self) -> None:
        self.load_rows_into_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "termination_date": None,
                    "supervision_type_raw_text": "MEDIUM-PPO-ISC",
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 2,
                    "sentence_id": 21,
                    "sentence_metadata": '{"SENTENCE_SOURCE": "ISC"}',
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCE_SERVING_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 2,
                    "sentence_id": 21,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])
