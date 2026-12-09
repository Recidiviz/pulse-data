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
"""Tests for the NEEDS_TFAC_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.calculator.query.state.views.sessions.assessment_score_sessions import (
    ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER,
)
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    complete_thinking_for_a_change,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    intake_lsir_score_at_least_24,
    needs_no_core_program_other_than_tfac,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_tfac_from_rules import (
    US_IX_TFAC_ASSIGNMENT_CRITERIA_VIEW_BUILDER,
    US_IX_TFAC_ASSIGNMENT_RULE,
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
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
_NEEDS_ART_ADDRESS = BigQueryAddress(
    dataset_id="task_eligibility_spans_us_ix",
    table_id="needs_art_from_rules__collapsed_materialized",
)


class NeedsTfacTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_TFAC_FROM_RULES eligibility spans view, run on the real criteria and
    completion event queries rather than on mocked criteria output."""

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
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("program_id", "STRING"),
                bigquery.SchemaField("participation_status", "STRING"),
                bigquery.SchemaField("discharge_date", "DATE"),
            ],
        )
        self.create_mock_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date", "DATE"),
            ],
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

    def _materialize(self, view_builder: BigQueryViewBuilder) -> None:
        self.bq_client.create_dataset_if_necessary(
            view_builder.table_for_query.dataset_id
        )
        self.bq_client.create_table_from_query(
            address=view_builder.table_for_query,
            query=view_builder.build().view_query,
            use_query_cache=False,
            overwrite=True,
        )

    def _load_incarcerated_person(
        self, *, person_id: int, intake_lsir_score: int | None
    ) -> None:
        """Loads someone incarcerated since 2025-01-01, with an intake LSI-R from
        2025-02-01 unless intake_lsir_score is None."""
        self.load_rows_into_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                },
            ],
        )
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": date(2025, 1, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        if intake_lsir_score is None:
            return
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": intake_lsir_score,
                },
            ],
        )

    def _run_needs_tfac_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_thinking_for_a_change.VIEW_BUILDER,
            intake_lsir_score_at_least_24.VIEW_BUILDER,
            needs_no_core_program_other_than_tfac.VIEW_BUILDER,
            US_IX_TFAC_ASSIGNMENT_CRITERIA_VIEW_BUILDER,
            US_IX_TFAC_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
        ]:
            self._materialize(view_builder)
        self.run_query_test(
            f"""
            SELECT
                * EXCEPT (reasons, reasons_v2),
                TO_JSON_STRING(reasons) AS reasons,
                TO_JSON_STRING(reasons_v2) AS reasons_v2
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY person_id, start_date
            """,
            expected_result=expected_result,
        )

    def test_span_with_a_high_intake_lsir_ends_when_tfac_is_completed(self) -> None:
        """Their intake LSI-R of 24 is from 2025-02-01. A lower LSI-R on 2025-06-01
        comes after intake, so it doesn't end their need."""
        self.load_rows_into_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                },
            ],
        )
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 1),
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
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": date(2025, 6, 1),
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 24,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_date": date(2025, 6, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 19,
                },
            ],
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: TFAC",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 9, 15),
                },
            ],
        )
        self._run_needs_tfac_query_test(
            expected_result=[
                # The intake LSI-R applies from the start of the incarceration.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_TFAC_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": date(2025, 9, 15),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":24,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":24,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_TFAC_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2025, 9, 15),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_COMPLETED_TFAC"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":24,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":{"program_completion_date":"2025-09-15"}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":24,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":{"program_completion_date":"2025-09-15"}}]',
                },
            ],
        )

    def test_low_intake_lsir_and_no_other_program_needs_tfac(self) -> None:
        self._load_incarcerated_person(person_id=1, intake_lsir_score=20)
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": False,
                },
            ],
        )
        self._run_needs_tfac_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_TFAC_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":20,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":20,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                },
            ],
        )

    def test_low_intake_lsir_and_another_program_does_not_need_tfac(self) -> None:
        self._load_incarcerated_person(person_id=1, intake_lsir_score=20)
        self.load_rows_into_table(
            _NEEDS_CBISUA_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "is_eligible": True,
                },
            ],
        )
        self._run_needs_tfac_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_TFAC_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC"
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":20,"needed_programs":["CBISUA"]}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":"2025-02-01","lsir_score":20,"needed_programs":["CBISUA"]}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                },
            ],
        )

    def test_no_intake_lsir_and_no_other_program_needs_tfac(self) -> None:
        # TODO(ID-691): Decide whether someone with no LSI-R should need TFAC.
        self._load_incarcerated_person(person_id=1, intake_lsir_score=None)
        self._run_needs_tfac_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_TFAC_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":null,"lsir_score":null,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_SCORE_AT_LEAST_24_OR_NEEDS_NO_CORE_PROGRAM_OTHER_THAN_TFAC","reason":{"lsir_assessment_date":null,"lsir_score":null,"needed_programs":null}},{"criteria_name":"US_IX_NOT_COMPLETED_TFAC","reason":null}]',
                },
            ],
        )
