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
"""Tests for the NEEDS_CBISUA_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.calculator.query.state.views.sessions.assessment_lsir_responses import (
    ASSESSMENT_LSIR_RESPONSES_VIEW_BUILDER,
)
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
    complete_cognitive_behavioral_interventions_for_substance_use,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    intake_lsir_alcohol_drug_score_at_least_4,
    intake_lsir_score_at_least_24,
    serving_for_drug_or_alcohol_offense,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_cbisua_from_rules import (
    US_IX_CBISUA_ASSIGNMENT_CRITERIA_VIEW_BUILDER,
    US_IX_CBISUA_ASSIGNMENT_RULE,
    US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_VIEW_BUILDER,
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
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


class NeedsCbisuaTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_CBISUA_FROM_RULES eligibility spans view, run on the real criteria and
    completion event queries rather than on mocked criteria output."""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("start_date", "DATE"),
                bigquery.SchemaField("end_date", "DATE"),
            ],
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

    def _run_needs_cbisua_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_cognitive_behavioral_interventions_for_substance_use.VIEW_BUILDER,
            intake_lsir_score_at_least_24.VIEW_BUILDER,
            intake_lsir_alcohol_drug_score_at_least_4.VIEW_BUILDER,
            serving_for_drug_or_alcohol_offense.VIEW_BUILDER,
            US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_VIEW_BUILDER,
            US_IX_CBISUA_ASSIGNMENT_CRITERIA_VIEW_BUILDER,
            US_IX_CBISUA_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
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

    def test_lsir_and_offense_paths_to_cbisua(self) -> None:
        """Person 1 needs CBISUA through their intake LSI-R and then completes it.
        Person 2 has a high intake LSI-R total but a low alcohol/drug score, so never
        needs it. Person 3 has a low intake LSI-R but is serving a sentence for a drug
        offense, so needs it. Person 4 has a low intake LSI-R but is serving a sentence
        for a DUI, so needs it."""
        self.load_rows_into_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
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
                }
                for person_id in (1, 2, 3, 4)
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_SCORE_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 1001,
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 24,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "assessment_id": 1002,
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 30,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "assessment_id": 1003,
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 10,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "assessment_id": 1004,
                    "assessment_date": date(2025, 2, 1),
                    "score_end_date_exclusive": None,
                    "assessment_type": "LSIR",
                    "assessment_class": "RISK",
                    "assessment_score": 10,
                },
            ],
        )
        self.load_rows_into_table(
            ASSESSMENT_LSIR_RESPONSES_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "assessment_id": 1001,
                    "assessment_date": date(2025, 2, 1),
                    "alcohol_drug_total": 4,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "assessment_id": 1002,
                    "assessment_date": date(2025, 2, 1),
                    "alcohol_drug_total": 3,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "assessment_id": 1003,
                    "assessment_date": date(2025, 2, 1),
                    "alcohol_drug_total": 0,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "assessment_id": 1004,
                    "assessment_date": date(2025, 2, 1),
                    "alcohol_drug_total": 0,
                },
            ],
        )
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 1),
                    "end_date_exclusive": None,
                    "sentence_id_array": [31],
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 1),
                    "end_date_exclusive": None,
                    "sentence_id_array": [41],
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "sentence_id": 31,
                    "statute": "I37-2732(C)(1)",
                    "is_drug": True,
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "sentence_id": 41,
                    "statute": "I18-8004 {F}",
                    "is_drug": False,
                },
            ],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "start_date": date(2025, 1, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "start_date": date(2025, 1, 1),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: CBI-SUA V3",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 9, 15),
                },
            ],
        )
        self._run_needs_cbisua_query_test(
            expected_result=[
                # The intake LSI-R applies from the start of the incarceration.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": date(2025, 9, 15),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":4,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":24}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":4,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":24}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2025, 9, 15),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_COMPLETED_CBISUA"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":4,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":24}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":{"program_completion_date":"2025-09-15"}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":4,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":24}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":{"program_completion_date":"2025-09-15"}}]',
                },
                # An LSI-R total of 30 isn't enough without an alcohol/drug score of 4.
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE"
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":3,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":30}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":3,"drug_or_alcohol_offense_statutes":null,"lsir_assessment_date":"2025-02-01","lsir_score":30}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                },
                # Their low LSI-R doesn't matter, since a drug offense meets the other branch.
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":0,"drug_or_alcohol_offense_statutes":["I37-2732(C)(1)"],"lsir_assessment_date":"2025-02-01","lsir_score":10}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":0,"drug_or_alcohol_offense_statutes":["I37-2732(C)(1)"],"lsir_assessment_date":"2025-02-01","lsir_score":10}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                },
                # A DUI meets the other branch too.
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "task_name": "NEEDS_CBISUA_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 1),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":0,"drug_or_alcohol_offense_statutes":["I18-8004 {F}"],"lsir_assessment_date":"2025-02-01","lsir_score":10}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_INTAKE_LSIR_ALCOHOL_DRUG_NEED_OR_SERVING_FOR_DRUG_OR_ALCOHOL_OFFENSE","reason":{"alcohol_drug_score":0,"drug_or_alcohol_offense_statutes":["I18-8004 {F}"],"lsir_assessment_date":"2025-02-01","lsir_score":10}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISUA","reason":null}]',
                },
            ],
        )
