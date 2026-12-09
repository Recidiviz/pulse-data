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
"""Tests for the complete_cognitive_behavioral_interventions_for_substance_use
completion event view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.completion_events.state_specific.us_ix.complete_cognitive_behavioral_interventions_for_substance_use import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_STATE_PROGRAM_ASSIGNMENT_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_program_assignment"
)


class CompleteCognitiveBehavioralInterventionsForSubstanceUseTest(
    BigQueryEmulatorTestCase
):
    """Tests for the complete_cognitive_behavioral_interventions_for_substance_use completion
    event view"""

    def test_every_cbisua_course_name_counts(self) -> None:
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
        self.load_rows_into_table(
            _STATE_PROGRAM_ASSIGNMENT_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "program_id": "JPA-CBI-SA",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2012, 8, 14),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "program_id": "PROGRAMS: CBI-SUA V3",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2012, 8, 14),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "program_id": "PROGRAMS: UC CBI-SA",
                    "participation_status": "DISCHARGED_SUCCESSFUL",
                    "discharge_date": date(2012, 8, 14),
                },
            ],
        )
        self.run_query_test(
            f"""
            SELECT *
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY person_id
            """,
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "completion_event_date": date(2012, 8, 14),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "completion_event_date": date(2012, 8, 14),
                },
                {
                    "state_code": "US_IX",
                    "person_id": 3,
                    "completion_event_date": date(2012, 8, 14),
                },
            ],
        )
