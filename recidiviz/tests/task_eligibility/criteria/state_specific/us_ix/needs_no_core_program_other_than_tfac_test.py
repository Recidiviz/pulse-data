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
"""Tests for the US_IX_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.needs_no_core_program_other_than_tfac import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_NEEDS_ART_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_art_from_rules__collapsed_materialized",
)
_NEEDS_CBISUA_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_cbisua_from_rules__collapsed_materialized",
)
_NEEDS_CBISO_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_cbiso_from_rules__collapsed_materialized",
)
_NEEDS_CHOICES_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_choices_from_rules__collapsed_materialized",
)
_NEEDS_CSOT_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_csot_from_rules__collapsed_materialized",
)


class NeedsNoCoreProgramOtherThanTfacTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.assertSetEqual(
            {
                _NEEDS_ART_ADDRESS,
                _NEEDS_CBISUA_ADDRESS,
                _NEEDS_CBISO_ADDRESS,
                _NEEDS_CHOICES_ADDRESS,
                _NEEDS_CSOT_ADDRESS,
            },
            VIEW_BUILDER.build().parent_tables,
        )
        for address in [
            _NEEDS_ART_ADDRESS,
            _NEEDS_CBISUA_ADDRESS,
            _NEEDS_CBISO_ADDRESS,
            _NEEDS_CHOICES_ADDRESS,
            _NEEDS_CSOT_ADDRESS,
        ]:
            self.create_mock_table(
                address,
                [
                    bigquery.SchemaField("state_code", "STRING"),
                    bigquery.SchemaField("person_id", "INTEGER"),
                    bigquery.SchemaField("start_date", "DATE"),
                    bigquery.SchemaField("end_date", "DATE"),
                    bigquery.SchemaField("task_name", "STRING"),
                    bigquery.SchemaField("is_eligible", "BOOLEAN"),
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

    def test_no_eligible_program_meets_criterion(self) -> None:
        self.load_rows_into_table(
            _NEEDS_ART_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CBISO_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CHOICES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CHOICES_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CSOT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "is_eligible": False,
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
                    "reason": '{"needed_programs":null}',
                    "reason_v2": {"needed_programs": None},
                },
            ]
        )

    def test_one_eligible_program_does_not_meet_criterion(self) -> None:
        self.load_rows_into_table(
            _NEEDS_ART_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CBISO_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CHOICES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CHOICES_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CSOT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "is_eligible": True,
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
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CBISUA"]}',
                    "reason_v2": {"needed_programs": ["CBISUA"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CBISO"]}',
                    "reason_v2": {"needed_programs": ["CBISO"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CHOICES"]}',
                    "reason_v2": {"needed_programs": ["CHOICES"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CSOT"]}',
                    "reason_v2": {"needed_programs": ["CSOT"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 5,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["ART"]}',
                    "reason_v2": {"needed_programs": ["ART"]},
                },
            ]
        )

    def test_overlapping_eligible_programs_list_every_program(self) -> None:
        self.load_rows_into_table(
            _NEEDS_CBISO_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 9, 1),
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "is_eligible": True,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 9, 1),
                    "end_date": None,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self.load_rows_into_table(
            _NEEDS_CSOT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 3, 5),
                    "end_date": None,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 3, 5),
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CBISO"]}',
                    "reason_v2": {"needed_programs": ["CBISO"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 3, 5),
                    "end_date": date(2025, 9, 1),
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CBISO","CSOT"]}',
                    "reason_v2": {"needed_programs": ["CBISO", "CSOT"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 9, 1),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CSOT"]}',
                    "reason_v2": {"needed_programs": ["CSOT"]},
                },
            ]
        )

    def test_completing_a_program_starts_a_met_span(self) -> None:
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 8, 4),
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": True,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 8, 4),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 8, 4),
                    "meets_criteria": False,
                    "reason": '{"needed_programs":["CBISUA"]}',
                    "reason_v2": {"needed_programs": ["CBISUA"]},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 8, 4),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"needed_programs":null}',
                    "reason_v2": {"needed_programs": None},
                },
            ]
        )

    def test_other_states_are_ignored(self) -> None:
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])
