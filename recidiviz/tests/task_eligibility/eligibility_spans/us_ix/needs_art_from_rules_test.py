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
"""Tests for the NEEDS_ART_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    complete_aggression_replacement_training,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    serving_for_art_qualifying_offense,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_art_from_rules import (
    US_IX_ART_ASSIGNMENT_RULE,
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


class NeedsArtTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_ART_FROM_RULES eligibility spans view, run on the real criteria and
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
        statute: str,
        is_violent_uniform: bool,
        uccs_description_uniform: str,
    ) -> None:
        """Loads someone incarcerated since 2025-01-10, serving one sentence with one
        charge that isn't a sex offense."""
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
                    "is_violent_uniform": is_violent_uniform,
                    "is_sex_offense": False,
                    "uccs_description_uniform": uccs_description_uniform,
                },
            ],
        )

    def _run_needs_art_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_aggression_replacement_training.VIEW_BUILDER,
            serving_for_art_qualifying_offense.VIEW_BUILDER,
            US_IX_ART_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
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

    def test_people_serving_for_a_violent_offense_need_art_until_they_complete_it(
        self,
    ) -> None:
        """Person 1 is serving for aggravated assault and completes ART during this
        incarceration. Person 2 is serving for aggravated assault and completed ART on
        an earlier prison term. Person 3 is serving for burglary."""
        self._load_incarcerated_person(
            person_id=1,
            statute="I18-905",
            is_violent_uniform=True,
            uccs_description_uniform="Aggravated Assault",
        )
        self._load_incarcerated_person(
            person_id=2,
            statute="I18-905",
            is_violent_uniform=True,
            uccs_description_uniform="Aggravated Assault",
        )
        self._load_incarcerated_person(
            person_id=3,
            statute="I18-1401",
            is_violent_uniform=False,
            uccs_description_uniform="Burglary",
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "PROGRAMS: ART",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2025, 6, 20),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "program_id": "PROGRAMS: ART",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2019, 6, 21),
                },
            ],
        )
        self._run_needs_art_query_test(
            expected_result=[
                # The need ends when they complete ART.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 6, 20),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":null},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":null},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2025, 6, 20),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_COMPLETED_ART"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":{"program_completion_date":"2025-06-20"}},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":{"program_completion_date":"2025-06-20"}},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                },
                # A completion on an earlier prison term counts.
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_NOT_COMPLETED_ART"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":{"program_completion_date":"2019-06-21"}},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":{"program_completion_date":"2019-06-21"}},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":{"art_qualifying_offense_statutes":["I18-905"]}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "task_name": "NEEDS_ART_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": ["US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE"],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":null},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_NOT_COMPLETED_ART","reason":null},{"criteria_name":"US_IX_SERVING_FOR_ART_QUALIFYING_OFFENSE","reason":null}]',
                },
            ],
        )
