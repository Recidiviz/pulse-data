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
"""Tests for the NEEDS_CSOT_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    complete_clinical_sex_offender_treatment,
)
from recidiviz.task_eligibility.criteria.general import is_male
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    has_sex_offender_alert,
    not_serving_a_rider_sentence,
    serving_a_rider_sentence,
    serving_for_sex_offense,
    serving_for_sex_offense_or_has_sex_offender_alert,
    static_99r_score_at_least_4,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_csot_from_rules import (
    US_IX_CSOT_ASSIGNMENT_RULE,
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
)
_PERSON_DEMOGRAPHICS_ADDRESS = BigQueryAddress(
    dataset_id="sessions", table_id="person_demographics_materialized"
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
_OFFENDER_ALERT_ADDRESS = BigQueryAddress(
    dataset_id="us_ix_raw_data_up_to_date_views",
    table_id="ind_Offender_Alert_latest_materialized",
)
_ALERT_ADDRESS = BigQueryAddress(
    dataset_id="us_ix_raw_data_up_to_date_views",
    table_id="ind_Alert_latest_materialized",
)
_STATE_PERSON_EXTERNAL_ID_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_person_external_id"
)
_STATE_ASSESSMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_assessment"
)
_US_IX_INCARCERATION_PERIOD_ADDRESS = BigQueryAddress(
    dataset_id="us_ix_normalized_state", table_id="state_incarceration_period"
)


class NeedsCsotTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_CSOT_FROM_RULES eligibility spans view, run on the real criteria and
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
            _PERSON_DEMOGRAPHICS_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("gender", "STRING"),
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
        self.create_mock_table(
            _OFFENDER_ALERT_ADDRESS,
            [
                bigquery.SchemaField("OffenderId", "STRING"),
                bigquery.SchemaField("AlertId", "STRING"),
                bigquery.SchemaField("StartDate", "STRING"),
                bigquery.SchemaField("EndDate", "STRING"),
            ],
        )
        self.create_mock_table(
            _ALERT_ADDRESS,
            [
                bigquery.SchemaField("AlertId", "STRING"),
                bigquery.SchemaField("AlertDesc", "STRING"),
            ],
        )
        self.create_mock_table(
            _STATE_PERSON_EXTERNAL_ID_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("external_id", "STRING"),
                bigquery.SchemaField("id_type", "STRING"),
            ],
        )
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
        self.create_mock_table(
            _US_IX_INCARCERATION_PERIOD_ADDRESS,
            [
                bigquery.SchemaField("state_code", "STRING"),
                bigquery.SchemaField("person_id", "INTEGER"),
                bigquery.SchemaField("admission_date", "DATE"),
                bigquery.SchemaField("release_date", "DATE"),
                bigquery.SchemaField("specialized_purpose_for_incarceration", "STRING"),
                bigquery.SchemaField(
                    "specialized_purpose_for_incarceration_raw_text", "STRING"
                ),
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

    def _load_incarcerated_person(
        self,
        *,
        person_id: int,
        gender: str,
        static_99r_score: int,
        is_rider: bool,
        statute: str = "I18-1508",
        is_sex_offense: bool = True,
    ) -> None:
        """Loads someone incarcerated since 2025-01-10, serving one sentence with one
        charge, with a Static-99R from that day."""
        self.load_rows_into_table(
            _STATE_ASSESSMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "assessment_date": date(2025, 1, 10),
                    "assessment_type": "STATIC_99",
                    "assessment_score": static_99r_score,
                },
            ],
        )
        self.load_rows_into_table(
            _US_IX_INCARCERATION_PERIOD_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "admission_date": date(2025, 1, 10),
                    "release_date": None,
                    "specialized_purpose_for_incarceration": (
                        "TREATMENT_IN_PRISON" if is_rider else "GENERAL"
                    ),
                    "specialized_purpose_for_incarceration_raw_text": None,
                },
            ],
        )
        self.load_rows_into_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                },
            ],
        )
        self.load_rows_into_table(
            _PERSON_DEMOGRAPHICS_ADDRESS,
            [{"state_code": "US_IX", "person_id": person_id, "gender": gender}],
        )
        self.load_rows_into_table(
            _COMPARTMENT_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "compartment_level_1": "INCARCERATION",
                },
            ],
        )
        self.load_rows_into_table(
            _OVERLAPPING_SENTENCE_SERVING_PERIODS_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": date(2025, 1, 10),
                    "end_date_exclusive": None,
                    "sentence_id_array": [person_id],
                },
            ],
        )
        self.load_rows_into_table(
            _SENTENCES_AND_CHARGES_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "sentence_id": person_id,
                    "statute": statute,
                    "is_sex_offense": is_sex_offense,
                },
            ],
        )

    def _run_needs_csot_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_clinical_sex_offender_treatment.VIEW_BUILDER,
            is_male.VIEW_BUILDER,
            serving_for_sex_offense.VIEW_BUILDER,
            has_sex_offender_alert.VIEW_BUILDER,
            serving_for_sex_offense_or_has_sex_offender_alert.VIEW_BUILDER,
            static_99r_score_at_least_4.VIEW_BUILDER,
            serving_a_rider_sentence.VIEW_BUILDER,
            not_serving_a_rider_sentence.VIEW_BUILDER,
            US_IX_CSOT_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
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

    def test_men_with_a_sex_offense_and_high_static_99r_need_csot(self) -> None:
        """Person 1 qualifies and completes CSOT. Person 2 qualifies except that
        they're a rider. Person 3 has a Static-99R of 3. Person 4 is a woman."""
        self._load_incarcerated_person(
            person_id=1, gender="MALE", static_99r_score=5, is_rider=False
        )
        self._load_incarcerated_person(
            person_id=2, gender="MALE", static_99r_score=5, is_rider=True
        )
        self._load_incarcerated_person(
            person_id=3, gender="MALE", static_99r_score=3, is_rider=False
        )
        self._load_incarcerated_person(
            person_id=4, gender="FEMALE", static_99r_score=5, is_rider=False
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: CSOT",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 9, 15),
                },
            ],
        )
        self._run_needs_csot_query_test(
            expected_result=[
                # The need ends when they complete CSOT.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 9, 15),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2025, 9, 15),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_COMPLETED_CSOT"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":{"program_completion_date":"2025-09-15"}},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":{"program_completion_date":"2025-09-15"}},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_SERVING_A_RIDER_SENTENCE"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":{"latest_rider_sentence_end_date":null,"latest_rider_period_start_date":"2025-01-10"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":{"latest_rider_sentence_end_date":null,"latest_rider_period_start_date":"2025-01-10"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_STATIC_99R_SCORE_AT_LEAST_4"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":3,"static_99r_assessment_date":"2025-01-10"}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":3,"static_99r_assessment_date":"2025-01-10"}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "task_name": "NEEDS_CSOT_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["IS_MALE"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"FEMALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"FEMALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CSOT","reason":null},{"criteria_name":"US_IX_NOT_SERVING_A_RIDER_SENTENCE","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}},{"criteria_name":"US_IX_STATIC_99R_SCORE_AT_LEAST_4","reason":{"static_99r_score":5,"static_99r_assessment_date":"2025-01-10"}}]',
                },
            ],
        )
