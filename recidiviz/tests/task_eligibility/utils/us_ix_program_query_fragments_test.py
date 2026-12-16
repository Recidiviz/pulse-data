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
"""Tests for the helpers in us_ix_program_query_fragments.py."""

import unittest
from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.calculator.query.state.views.analyst_data.us_ix.us_ix_program_plan_assignments import (
    US_IX_PROGRAM_PLAN_ASSIGNMENTS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.reference.us_ix_core_program import (
    UsIxCoreProgram,
)
from recidiviz.calculator.query.state.views.sessions.assessment_score_sessions import (
    ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.task_eligibility.task_completion_event_big_query_view_builder import (
    TaskCompletionEventType,
)
from recidiviz.task_eligibility.utils.us_ix_program_query_fragments import (
    us_ix_assigned_in_program_plan_criteria_view_builder,
    us_ix_completed_program_completion_event_view_builder,
    us_ix_completion_event_type_for_program,
    us_ix_intake_lsir_score_at_least_criteria_view_builder,
    us_ix_needs_program_from_program_plan_eligibility_spans_view_builder,
    us_ix_not_completed_program_criteria_view_builder,
    us_ix_not_completed_program_this_incarceration_criteria_view_builder,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_INTAKE_LSIR_SCORE_AT_LEAST_10_VIEW_BUILDER = (
    us_ix_intake_lsir_score_at_least_criteria_view_builder(
        criteria_name="US_IX_INTAKE_LSIR_SCORE_AT_LEAST_10",
        description="Intake LSI-R score of at least 10 test description",
        min_lsir_score_inclusive=10,
    )
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
)
_STATE_PROGRAM_ASSIGNMENT_SCHEMA = [
    bigquery.SchemaField("state_code", "STRING"),
    bigquery.SchemaField("person_id", "INTEGER"),
    bigquery.SchemaField("program_id", "STRING"),
    bigquery.SchemaField("participation_status", "STRING"),
    bigquery.SchemaField("discharge_date", "DATE"),
]


class UsIxCompletionEventTypeForProgramTest(unittest.TestCase):
    """Tests for us_ix_completion_event_type_for_program"""

    def test_tfac(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_THINKING_FOR_A_CHANGE,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.TFAC),
        )

    def test_cbisua(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_COGNITIVE_BEHAVIORAL_INTERVENTIONS_FOR_SUBSTANCE_USE,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.CBISUA),
        )

    def test_cbiso(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_COGNITIVE_BEHAVIORAL_INTERVENTIONS_FOR_SEXUAL_OFFENDING,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.CBISO),
        )

    def test_choices(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_CHOICES,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.CHOICES),
        )

    def test_csot(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_CLINICAL_SEX_OFFENDER_TREATMENT,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.CSOT),
        )

    def test_ap(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_ADVANCED_PRACTICES,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.AP),
        )

    def test_art(self) -> None:
        self.assertEqual(
            TaskCompletionEventType.COMPLETE_AGGRESSION_REPLACEMENT_TRAINING,
            us_ix_completion_event_type_for_program(UsIxCoreProgram.ART),
        )

    def test_every_program_has_a_completion_event_type(self) -> None:
        for program in UsIxCoreProgram:
            with self.subTest(program=program):
                us_ix_completion_event_type_for_program(program)


class UsIxIntakeLsirScoreAtLeastCriteriaTest(BigQueryEmulatorTestCase):
    """Tests for us_ix_intake_lsir_score_at_least_criteria_view_builder"""

    def setUp(self) -> None:
        super().setUp()
        self.assertSetEqual(
            {
                COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
                ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            },
            _INTAKE_LSIR_SCORE_AT_LEAST_10_VIEW_BUILDER.build().parent_tables,
        )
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

    def _run_criterion_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({_INTAKE_LSIR_SCORE_AT_LEAST_10_VIEW_BUILDER.build().view_query})
            ORDER BY person_id, start_date
            """,
            expected_result=expected_result,
        )

    def test_intake_score_at_threshold_meets_criterion_and_one_below_does_not(
        self,
    ) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 10,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 9,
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
                    "reason": '{"lsir_score":10,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 10,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"lsir_score":9,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 9,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
            ]
        )

    def test_lsir_after_intake_does_not_change_criterion(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": date(2025, 8, 1),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 14,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2025, 8, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 7,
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
                    "reason": '{"lsir_score":14,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 14,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
            ]
        )

    def test_lsir_within_90_days_of_admission_is_the_intake_lsir(self) -> None:
        """The 90th day after a 2025-01-10 admission is 2025-04-10."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": date(2025, 4, 9),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 7,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2025, 4, 9),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 14,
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
                    "reason": '{"lsir_score":14,"lsir_assessment_date":"2025-04-09"}',
                    "reason_v2": {
                        "lsir_score": 14,
                        "lsir_assessment_date": "2025-04-09",
                    },
                },
            ]
        )

    def test_lsir_more_than_90_days_after_admission_is_not_the_intake_lsir(
        self,
    ) -> None:
        """The 90th day after a 2025-01-10 admission is 2025-04-10."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": date(2025, 4, 11),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 7,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2025, 4, 11),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 14,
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
                    "reason": '{"lsir_score":7,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 7,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
            ]
        )

    def test_incarceration_shorter_than_90_days_ignores_lsir_after_release(
        self,
    ) -> None:
        """They're released on 2025-02-20, before their 90th day, so the LSI-R from
        2025-03-15, after release, isn't their intake LSI-R."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": date(2025, 2, 20),
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": date(2025, 3, 15),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 14,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2025, 3, 15),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 7,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 2, 20),
                    "meets_criteria": True,
                    "reason": '{"lsir_score":14,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 14,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
            ]
        )

    def test_each_incarceration_has_its_own_intake_lsir(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2021, 3, 1),
                    "end_date_exclusive": date(2022, 3, 1),
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2021, 2, 1),
                    "score_end_date_exclusive": date(2024, 11, 2),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 14,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 7,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2021, 3, 1),
                    "end_date": date(2022, 3, 1),
                    "meets_criteria": True,
                    "reason": '{"lsir_score":14,"lsir_assessment_date":"2021-02-01"}',
                    "reason_v2": {
                        "lsir_score": 14,
                        "lsir_assessment_date": "2021-02-01",
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"lsir_score":7,"lsir_assessment_date":"2024-11-02"}',
                    "reason_v2": {
                        "lsir_score": 7,
                        "lsir_assessment_date": "2024-11-02",
                    },
                },
            ]
        )

    def test_no_lsir_does_not_meet_criterion(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"lsir_score":null,"lsir_assessment_date":null}',
                    "reason_v2": {
                        "lsir_score": None,
                        "lsir_assessment_date": None,
                    },
                },
            ]
        )

    def test_other_assessment_types_are_ignored(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "STATIC_99",
                    "assessment_class": "RISK",
                    "assessment_score": 30,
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
                    "reason": '{"lsir_score":null,"lsir_assessment_date":null}',
                    "reason_v2": {
                        "lsir_score": None,
                        "lsir_assessment_date": None,
                    },
                },
            ]
        )

    def test_other_assessment_classes_are_ignored(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "SOCIAL",
                    "assessment_score": 30,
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
                    "reason": '{"lsir_score":null,"lsir_assessment_date":null}',
                    "reason_v2": {
                        "lsir_score": None,
                        "lsir_assessment_date": None,
                    },
                },
            ]
        )

    def test_supervision_is_ignored(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "SUPERVISION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 30,
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])

    def test_other_states_are_ignored(self) -> None:
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "assessment_date": date(2024, 11, 2),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 30,
                },
            ],
        )
        self._run_criterion_query_test(expected_result=[])


class UsIxCompletedProgramCompletionEventTest(BigQueryEmulatorTestCase):
    """Tests for us_ix_completed_program_completion_event_view_builder"""

    def setUp(self) -> None:
        super().setUp()
        self.view_builder = us_ix_completed_program_completion_event_view_builder(
            UsIxCoreProgram.TFAC
        )
        self.assertSetEqual(
            {_STATE_PROGRAM_ASSIGNMENT_ADDRESS},
            self.view_builder.build().parent_tables,
        )
        self.create_mock_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS, _STATE_PROGRAM_ASSIGNMENT_SCHEMA
        )

    def _run_completion_event_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT *
            FROM ({self.view_builder.build().view_query})
            ORDER BY person_id, completion_event_date
            """,
            expected_result=expected_result,
        )

    def test_only_successful_discharges_count(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_UNSUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
            ],
        )
        self._run_completion_event_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "completion_event_date": date(2026, 4, 2),
                },
            ],
        )

    def test_successful_discharge_without_a_date_does_not_count(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": None,
                },
            ],
        )
        self._run_completion_event_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "completion_event_date": date(2026, 4, 2),
                },
            ],
        )

    def test_other_program_completions_do_not_count(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: ART",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
            ],
        )
        self._run_completion_event_query_test(expected_result=[])

    def test_same_day_completions_produce_one_event(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "JPA-T4C",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
            ],
        )
        self._run_completion_event_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "completion_event_date": date(2026, 4, 2),
                },
            ],
        )

    def test_replaced_course_completion_is_not_a_completion_event(self) -> None:
        self.view_builder = us_ix_completed_program_completion_event_view_builder(
            UsIxCoreProgram.CBISO
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "SOTP, SO SANE-M - LEGACY",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2014, 9, 12),
                },
            ],
        )
        self._run_completion_event_query_test(expected_result=[])

    def test_other_states_are_ignored(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_XX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2026, 4, 2),
                },
            ],
        )
        self._run_completion_event_query_test(expected_result=[])


class UsIxNotCompletedProgramCriteriaTest(BigQueryEmulatorTestCase):
    """Tests for us_ix_not_completed_program_criteria_view_builder"""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS, _STATE_PROGRAM_ASSIGNMENT_SCHEMA
        )

    def _run_criterion_query_test(
        self, *, program: UsIxCoreProgram, expected_result: list[dict]
    ) -> None:
        view_builder = us_ix_not_completed_program_criteria_view_builder(program)
        self.assertSetEqual(
            {_STATE_PROGRAM_ASSIGNMENT_ADDRESS}, view_builder.build().parent_tables
        )
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({view_builder.build().view_query})
            ORDER BY person_id
            """,
            expected_result=expected_result,
        )

    def test_completion_span_starts_at_first_completion_and_stays_open(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2024, 3, 1),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 6, 1),
                },
            ],
        )
        self._run_criterion_query_test(
            program=UsIxCoreProgram.TFAC,
            expected_result=[
                # The second completion doesn't start a new span.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2024-03-01"}',
                    "reason_v2": {"program_completion_date": "2024-03-01"},
                },
            ],
        )

    def test_replaced_course_completion_starts_the_completion_span(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "SOTP, SO SANE-M - LEGACY",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2014, 9, 12),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "program_id": "PROGRAMS: UC CBI-SO",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 6, 1),
                },
            ],
        )
        self._run_criterion_query_test(
            program=UsIxCoreProgram.CBISO,
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2014, 9, 12),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2014-09-12"}',
                    "reason_v2": {"program_completion_date": "2014-09-12"},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 6, 1),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2025-06-01"}',
                    "reason_v2": {"program_completion_date": "2025-06-01"},
                },
            ],
        )

    def test_sex_offender_assessment_group_completion_does_not_count(self) -> None:
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "SOTP, SO SEX OFFENDER ASSESSMENT GROUP - LEGACY",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2014, 9, 12),
                },
            ],
        )
        self._run_criterion_query_test(
            program=UsIxCoreProgram.CBISO, expected_result=[]
        )


class UsIxNotCompletedProgramThisIncarcerationCriteriaTest(BigQueryEmulatorTestCase):
    """Tests for us_ix_not_completed_program_this_incarceration_criteria_view_builder"""

    def setUp(self) -> None:
        super().setUp()
        self.view_builder = (
            us_ix_not_completed_program_this_incarceration_criteria_view_builder(
                UsIxCoreProgram.AP
            )
        )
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
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS, _STATE_PROGRAM_ASSIGNMENT_SCHEMA
        )

    def _load_sessions(self, sessions: list[tuple[date, date | None, str]]) -> None:
        """Loads person 1's super sessions, each given as (start_date,
        end_date_exclusive, compartment_level_1)."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": start_date,
                    "end_date_exclusive": end_date_exclusive,
                    "compartment_level_1": compartment_level_1,
                }
                for start_date, end_date_exclusive, compartment_level_1 in sessions
            ],
        )

    def _load_completions(self, completion_dates: list[date]) -> None:
        """Loads person 1's successful Advanced Practices discharges."""
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: ADVANCED PRACTICES",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": completion_date,
                }
                for completion_date in completion_dates
            ],
        )

    def _run_criterion_query_test(self, expected_result: list[dict]) -> None:
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({self.view_builder.build().view_query})
            ORDER BY start_date
            """,
            expected_result=expected_result,
        )

    def test_completion_span_lasts_until_the_incarceration_ends(self) -> None:
        """The 2024-03-01 completion is the first during the 2023-11-01
        incarceration, so the second one doesn't start a new span."""
        self._load_sessions([(date(2023, 11, 1), date(2025, 2, 1), "INCARCERATION")])
        self._load_completions([date(2024, 3, 1), date(2024, 9, 1)])
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2024, 3, 1),
                    "end_date": date(2025, 2, 1),
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2024-03-01"}',
                    "reason_v2": {"program_completion_date": "2024-03-01"},
                },
            ]
        )

    def test_replaced_course_completion_counts(self) -> None:
        self.view_builder = (
            us_ix_not_completed_program_this_incarceration_criteria_view_builder(
                UsIxCoreProgram.CBISO
            )
        )
        self._load_sessions([(date(2013, 11, 1), date(2016, 2, 1), "INCARCERATION")])
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "SOTP, SO SANE-M - LEGACY",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2014, 9, 12),
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2014, 9, 12),
                    "end_date": date(2016, 2, 1),
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2014-09-12"}',
                    "reason_v2": {"program_completion_date": "2014-09-12"},
                },
            ]
        )

    def test_completion_during_an_earlier_incarceration_does_not_count(self) -> None:
        """The 2021 completion only covers the earlier incarceration, so the
        criterion is met again from the 2025-01-10 admission until the 2025-08-04
        completion."""
        self._load_sessions(
            [
                (date(2020, 6, 1), date(2022, 1, 1), "INCARCERATION"),
                (date(2022, 1, 1), date(2025, 1, 10), "SUPERVISION"),
                (date(2025, 1, 10), None, "INCARCERATION"),
            ]
        )
        self._load_completions([date(2021, 5, 3), date(2025, 8, 4)])
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2021, 5, 3),
                    "end_date": date(2022, 1, 1),
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2021-05-03"}',
                    "reason_v2": {"program_completion_date": "2021-05-03"},
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 8, 4),
                    "end_date": None,
                    "meets_criteria": False,
                    "reason": '{"program_completion_date":"2025-08-04"}',
                    "reason_v2": {"program_completion_date": "2025-08-04"},
                },
            ]
        )

    def test_completion_outside_incarceration_does_not_count(self) -> None:
        self._load_sessions([(date(2022, 1, 1), None, "SUPERVISION")])
        self._load_completions([date(2023, 4, 12)])
        self._run_criterion_query_test(expected_result=[])

    def test_completion_after_release_does_not_count(self) -> None:
        """Completing the program on supervision after release doesn't reach back
        into the incarceration that ended."""
        self._load_sessions(
            [
                (date(2020, 6, 1), date(2022, 1, 1), "INCARCERATION"),
                (date(2022, 1, 1), None, "SUPERVISION"),
            ]
        )
        self._load_completions([date(2023, 4, 12)])
        self._run_criterion_query_test(expected_result=[])


class UsIxAssignedInProgramPlanCriteriaTest(BigQueryEmulatorTestCase):
    """Tests for us_ix_assigned_in_program_plan_criteria_view_builder"""

    def setUp(self) -> None:
        super().setUp()
        self.view_builder = us_ix_assigned_in_program_plan_criteria_view_builder(
            UsIxCoreProgram.TFAC
        )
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
            US_IX_PROGRAM_PLAN_ASSIGNMENTS_VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("offender_note_id", "STRING"),
                bigquery.SchemaField("note_date", "DATE"),
                bigquery.SchemaField("program", "STRING"),
                bigquery.SchemaField("is_assigned", "BOOLEAN"),
            ],
        )

    def _load_sessions(self, sessions: list[tuple[date, date | None, str]]) -> None:
        """Loads person 1's super sessions, each given as (start_date,
        end_date_exclusive, compartment_level_1)."""
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": start_date,
                    "end_date_exclusive": end_date_exclusive,
                    "compartment_level_1": compartment_level_1,
                }
                for start_date, end_date_exclusive, compartment_level_1 in sessions
            ],
        )

    def _load_program_plans(
        self, program_plans: list[tuple[str, date, UsIxCoreProgram, bool]]
    ) -> None:
        """Loads person 1's Program Plan rows, each given as (offender_note_id,
        note_date, program, is_assigned)."""
        self.load_rows_into_table(
            US_IX_PROGRAM_PLAN_ASSIGNMENTS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "offender_note_id": offender_note_id,
                    "note_date": note_date,
                    "program": program.value,
                    "is_assigned": is_assigned,
                }
                for offender_note_id, note_date, program, is_assigned in program_plans
            ],
        )

    def _run_criterion_query_test(
        self, expected_spans: list[tuple[date, date | None, bool, date]]
    ) -> None:
        """Checks person 1's spans, each given as (start_date, end_date,
        meets_criteria, program_plan_note_date)."""
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({self.view_builder.build().view_query})
            ORDER BY start_date
            """,
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": start_date,
                    "end_date": end_date,
                    "meets_criteria": meets_criteria,
                    "reason": f'{{"program_plan_note_date":"{note_date.isoformat()}"}}',
                    "reason_v2": {"program_plan_note_date": note_date.isoformat()},
                }
                for start_date, end_date, meets_criteria, note_date in expected_spans
            ],
        )

    def test_span_runs_from_plan_note_to_incarceration_end(self) -> None:
        self._load_sessions([(date(2025, 5, 1), date(2026, 2, 1), "INCARCERATION")])
        self._load_program_plans(
            [("701", date(2025, 6, 12), UsIxCoreProgram.TFAC, True)]
        )
        self._run_criterion_query_test(
            [(date(2025, 6, 12), date(2026, 2, 1), True, date(2025, 6, 12))]
        )

    def test_span_stays_open_while_incarcerated(self) -> None:
        self._load_sessions([(date(2025, 5, 1), None, "INCARCERATION")])
        self._load_program_plans(
            [("701", date(2025, 6, 12), UsIxCoreProgram.TFAC, True)]
        )
        self._run_criterion_query_test(
            [(date(2025, 6, 12), None, True, date(2025, 6, 12))]
        )

    def test_later_plan_without_the_program_ends_the_need(self) -> None:
        self._load_sessions([(date(2025, 5, 1), date(2026, 2, 1), "INCARCERATION")])
        self._load_program_plans(
            [
                ("701", date(2025, 6, 12), UsIxCoreProgram.TFAC, True),
                ("702", date(2025, 9, 3), UsIxCoreProgram.TFAC, False),
            ]
        )
        self._run_criterion_query_test(
            [
                (date(2025, 6, 12), date(2025, 9, 3), True, date(2025, 6, 12)),
                (date(2025, 9, 3), date(2026, 2, 1), False, date(2025, 9, 3)),
            ]
        )

    def test_same_day_plans_assign_the_program_if_either_does(self) -> None:
        self._load_sessions([(date(2025, 5, 1), date(2026, 2, 1), "INCARCERATION")])
        self._load_program_plans(
            [
                ("701", date(2025, 6, 12), UsIxCoreProgram.TFAC, False),
                ("702", date(2025, 6, 12), UsIxCoreProgram.TFAC, True),
            ]
        )
        self._run_criterion_query_test(
            [(date(2025, 6, 12), date(2026, 2, 1), True, date(2025, 6, 12))]
        )

    def test_plan_from_earlier_incarceration_does_not_carry_over(self) -> None:
        self._load_sessions(
            [
                (date(2020, 6, 1), date(2022, 1, 1), "INCARCERATION"),
                (date(2022, 1, 1), date(2025, 5, 1), "SUPERVISION"),
                (date(2025, 5, 1), None, "INCARCERATION"),
            ]
        )
        self._load_program_plans(
            [
                ("701", date(2020, 7, 15), UsIxCoreProgram.TFAC, True),
                ("702", date(2025, 6, 12), UsIxCoreProgram.TFAC, False),
            ]
        )
        self._run_criterion_query_test(
            [
                (date(2020, 7, 15), date(2022, 1, 1), True, date(2020, 7, 15)),
                (date(2025, 6, 12), None, False, date(2025, 6, 12)),
            ]
        )

    def test_plan_dated_outside_an_incarceration_is_ignored(self) -> None:
        self._load_sessions(
            [
                (date(2024, 1, 1), date(2025, 5, 1), "SUPERVISION"),
                (date(2025, 5, 1), None, "INCARCERATION"),
            ]
        )
        self._load_program_plans(
            [("701", date(2024, 11, 20), UsIxCoreProgram.TFAC, True)]
        )
        self._run_criterion_query_test([])

    def test_other_programs_are_ignored(self) -> None:
        self._load_sessions([(date(2025, 5, 1), None, "INCARCERATION")])
        self._load_program_plans(
            [
                ("701", date(2025, 6, 12), UsIxCoreProgram.TFAC, True),
                ("702", date(2025, 9, 3), UsIxCoreProgram.ART, True),
            ]
        )
        self._run_criterion_query_test(
            [(date(2025, 6, 12), None, True, date(2025, 6, 12))]
        )


class UsIxNeedsProgramFromProgramPlanEligibilitySpansTest(unittest.TestCase):
    """Tests for us_ix_needs_program_from_program_plan_eligibility_spans_view_builder"""

    def test_need_ends_at_a_later_plan_or_a_completion_this_incarceration(
        self,
    ) -> None:
        view_builder = (
            us_ix_needs_program_from_program_plan_eligibility_spans_view_builder(
                program=UsIxCoreProgram.CBISO, description="CBISO test description"
            )
        )
        self.assertEqual("NEEDS_CBISO_FROM_PROGRAM_PLAN", view_builder.task_name)
        self.assertEqual(
            [
                "US_IX_ASSIGNED_CBISO_IN_PROGRAM_PLAN",
                "US_IX_NOT_COMPLETED_CBISO_THIS_INCARCERATION",
            ],
            [
                criteria_view_builder.criteria_name
                for criteria_view_builder in view_builder.criteria_spans_view_builders
            ],
        )
