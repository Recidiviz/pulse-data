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
"""Tests for the NEEDS_CBISO_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    complete_cognitive_behavioral_interventions_for_sexual_offending,
)
from recidiviz.task_eligibility.criteria.general import is_male
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    has_sex_offender_alert,
    serving_for_sex_offense,
    serving_for_sex_offense_or_has_sex_offender_alert,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_cbiso_from_rules import (
    US_IX_CBISO_ASSIGNMENT_RULE,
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


class NeedsCbisoTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_CBISO_FROM_RULES eligibility spans view, run on the real criteria and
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
        self.load_rows_into_table(
            _ALERT_ADDRESS,
            [{"AlertId": "62", "AlertDesc": "Sex Offender Registration Required"}],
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
        statute: str,
        is_sex_offense: bool,
        has_registration_alert: bool = False,
    ) -> None:
        """Loads someone incarcerated since 2025-01-10, serving one sentence with one
        charge, optionally with a sex offender registration alert from 2014-08-02."""
        self.load_rows_into_table(
            _STATE_PERSON_EXTERNAL_ID_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "external_id": f"DOC{person_id}",
                    "id_type": "US_IX_DOC",
                },
            ],
        )
        if has_registration_alert:
            self.load_rows_into_table(
                _OFFENDER_ALERT_ADDRESS,
                [
                    {
                        "OffenderId": f"DOC{person_id}",
                        "AlertId": "62",
                        "StartDate": "2014-08-02 00:00:00",
                        "EndDate": None,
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

    def _run_needs_cbiso_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_cognitive_behavioral_interventions_for_sexual_offending.VIEW_BUILDER,
            is_male.VIEW_BUILDER,
            serving_for_sex_offense.VIEW_BUILDER,
            has_sex_offender_alert.VIEW_BUILDER,
            serving_for_sex_offense_or_has_sex_offender_alert.VIEW_BUILDER,
            US_IX_CBISO_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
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

    def test_men_serving_for_a_sex_offense_need_cbiso(self) -> None:
        """Person 1 is a man serving for a sex offense who completes CBISO. Person 2
        is a woman serving for a sex offense. Person 3 is a man serving for a drug
        offense. Person 4 is a man serving for a drug offense who has a sex offender
        registration alert."""
        self._load_incarcerated_person(
            person_id=1, gender="MALE", statute="I18-1508", is_sex_offense=True
        )
        self._load_incarcerated_person(
            person_id=2, gender="FEMALE", statute="I18-1508", is_sex_offense=True
        )
        self._load_incarcerated_person(
            person_id=3, gender="MALE", statute="I37-2732(C)(1)", is_sex_offense=False
        )
        self._load_incarcerated_person(
            person_id=4,
            gender="MALE",
            statute="I37-2732(C)(1)",
            is_sex_offense=False,
            has_registration_alert=True,
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: UC CBI-SO",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 9, 15),
                },
            ],
        )
        self._run_needs_cbiso_query_test(
            expected_result=[
                # The need ends when they complete CBISO.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 9, 15),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2025, 9, 15),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_NOT_COMPLETED_CBISO",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":{"program_completion_date":"2025-09-15"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":{"program_completion_date":"2025-09-15"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                },
                # Women serving for a sex offense get Choices, not CBISO.
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "IS_MALE",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"FEMALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"FEMALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":null}]',
                },
                # A sex offender alert is enough without a sex offense sentence.
                {
                    "state_code": "US_IX",
                    "person_id": 4,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":"Sex Offender Registration Required","latest_alert_ids":"62","sex_offense_statutes":null}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":"Sex Offender Registration Required","latest_alert_ids":"62","sex_offense_statutes":null}}]',
                },
            ],
        )

    def test_sane_completion_ends_the_need(self) -> None:
        self._load_incarcerated_person(
            person_id=1, gender="MALE", statute="I18-1508", is_sex_offense=True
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
        self._run_needs_cbiso_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_NOT_COMPLETED_CBISO",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":{"program_completion_date":"2014-09-12"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":{"program_completion_date":"2014-09-12"}},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                },
            ],
        )

    def test_sex_offender_assessment_group_completion_does_not_end_the_need(
        self,
    ) -> None:
        self._load_incarcerated_person(
            person_id=1, gender="MALE", statute="I18-1508", is_sex_offense=True
        )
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
        self._run_needs_cbiso_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_CBISO_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                    "reasons_v2": '[{"criteria_name":"IS_MALE","reason":{"gender":"MALE"}},{"criteria_name":"US_IX_NOT_COMPLETED_CBISO","reason":null},{"criteria_name":"US_IX_SERVING_FOR_SEX_OFFENSE_OR_HAS_SEX_OFFENDER_ALERT","reason":{"latest_alert_descriptions":null,"latest_alert_ids":null,"sex_offense_statutes":["I18-1508"]}}]',
                },
            ],
        )
