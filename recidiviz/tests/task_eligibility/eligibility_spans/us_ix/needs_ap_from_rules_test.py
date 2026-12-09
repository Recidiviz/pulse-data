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
"""Tests for the NEEDS_AP_FROM_RULES eligibility spans view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import BigQueryViewBuilder
from recidiviz.calculator.query.state.views.sessions.compartment_level_1_super_sessions import (
    COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER,
)
from recidiviz.task_eligibility.candidate_populations.general import (
    incarceration_population,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_ix import (
    complete_advanced_practices,
    complete_cognitive_behavioral_interventions_for_substance_use,
    complete_thinking_for_a_change,
)
from recidiviz.task_eligibility.criteria.state_specific.us_ix import (
    completed_tfac_and_cbisua_before_incarceration,
)
from recidiviz.task_eligibility.eligibility_spans.us_ix.needs_ap_from_rules import (
    US_IX_AP_ASSIGNMENT_RULE,
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
)


class NeedsApTest(BigQueryEmulatorTestCase):
    """Tests for the NEEDS_AP_FROM_RULES eligibility spans view, run on the real criteria and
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

    def _run_needs_ap_query_test(self, expected_result: list[dict]) -> None:
        # Each view is materialized after the views it reads.
        for view_builder in [
            complete_thinking_for_a_change.VIEW_BUILDER,
            complete_cognitive_behavioral_interventions_for_substance_use.VIEW_BUILDER,
            complete_advanced_practices.VIEW_BUILDER,
            completed_tfac_and_cbisua_before_incarceration.VIEW_BUILDER,
            US_IX_AP_ASSIGNMENT_RULE.not_completed_criteria_view_builder,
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

    def test_returning_residents_who_completed_tfac_and_cbisua_need_ap(self) -> None:
        """Person 1 completed TFAC, CBISUA, and Advanced Practices during an earlier
        incarceration, returns on 2025-01-10, and completes Advanced Practices again.
        Person 2 completed only TFAC before returning."""
        incarcerations = [
            (1, date(2018, 1, 5), date(2020, 2, 1)),
            (1, date(2025, 1, 10), None),
            (2, date(2025, 1, 10), None),
        ]
        self.load_rows_into_table(
            incarceration_population.VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": start_date,
                    "end_date": end_date,
                }
                for person_id, start_date, end_date in incarcerations
            ],
        )
        self.load_rows_into_table(
            COMPARTMENT_LEVEL_1_SUPER_SESSIONS_VIEW_BUILDER.table_for_query,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "start_date": start_date,
                    "end_date_exclusive": end_date,
                    "compartment_level_1": "INCARCERATION",
                }
                for person_id, start_date, end_date in incarcerations
            ],
        )
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "program_id": program_id,
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": discharge_date,
                }
                for person_id, program_id, discharge_date in [
                    (1, "PROGRAMS: TFAC", date(2019, 3, 8)),
                    (1, "PROGRAMS: CBI-SUA V3", date(2019, 7, 20)),
                    (1, "PROGRAMS: ADVANCED PRACTICES", date(2019, 12, 15)),
                    (1, "PROGRAMS: ADVANCED PRACTICES", date(2025, 8, 4)),
                    (2, "PROGRAMS: TFAC", date(2019, 3, 8)),
                ]
            ],
        )
        self._run_needs_ap_query_test(
            expected_result=[
                # Nothing was completed before the first incarceration.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_AP_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2018, 1, 5),
                    "end_date": date(2019, 12, 15),
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION",
                    ],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":null,"cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":null,"cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_AP_FROM_RULES",
                    "task_eligibility_span_id": 2,
                    "start_date": date(2019, 12, 15),
                    "end_date": date(2020, 2, 1),
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION",
                        "US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION",
                    ],
                    "end_reason": "LEFT_CANDIDATE_POPULATION",
                    "reasons": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":null,"cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":{"program_completion_date":"2019-12-15"}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":null,"cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":{"program_completion_date":"2019-12-15"}}]',
                },
                # The Advanced Practices completion from 2019 doesn't count on return.
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_AP_FROM_RULES",
                    "task_eligibility_span_id": 3,
                    "start_date": date(2025, 1, 10),
                    "end_date": date(2025, 8, 4),
                    "is_eligible": True,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [],
                    "end_reason": "TASK_COMPLETED",
                    "reasons": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":"2019-07-20"}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":"2019-07-20"}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "task_name": "NEEDS_AP_FROM_RULES",
                    "task_eligibility_span_id": 4,
                    "start_date": date(2025, 8, 4),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":"2019-07-20"}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":{"program_completion_date":"2025-08-04"}}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":"2019-07-20"}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":{"program_completion_date":"2025-08-04"}}]',
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "task_name": "NEEDS_AP_FROM_RULES",
                    "task_eligibility_span_id": 1,
                    "start_date": date(2025, 1, 10),
                    "end_date": None,
                    "is_eligible": False,
                    "is_almost_eligible": False,
                    "ineligible_criteria": [
                        "US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION",
                    ],
                    "end_reason": None,
                    "reasons": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                    "reasons_v2": '[{"criteria_name":"US_IX_COMPLETED_TFAC_AND_CBISUA_BEFORE_INCARCERATION","reason":{"tfac_completion_date":"2019-03-08","cbisua_completion_date":null}},{"criteria_name":"US_IX_NOT_COMPLETED_AP_THIS_INCARCERATION","reason":null}]',
                },
            ],
        )
