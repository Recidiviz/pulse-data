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
"""Tests for the US_TN_SUPERVISION_TYPE_IS_MISDEMEANOR_PROBATIONER criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_tn.supervision_type_is_misdemeanor_probationer import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_SUPERVISION_PERIOD_ADDRESS = BigQueryAddress(
    dataset_id="normalized_state", table_id="state_supervision_period"
)


def _period(
    *,
    state_code: str,
    person_id: int,
    raw_text: str,
) -> dict:
    return {
        "state_code": state_code,
        "person_id": person_id,
        "start_date": date(2026, 11, 20),
        "termination_date": None,
        "supervision_type_raw_text": raw_text,
    }


class SupervisionTypeIsMisdemeanorProbationerTest(BigQueryEmulatorTestCase):
    """Tests for the US_TN_SUPERVISION_TYPE_IS_MISDEMEANOR_PROBATIONER criterion view"""

    def setUp(self) -> None:
        super().setUp()
        self.assertSetEqual(
            {_SUPERVISION_PERIOD_ADDRESS},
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

    def test_misdemeanor_case_types_meet_criteria(self) -> None:
        self.load_rows_into_table(
            _SUPERVISION_PERIOD_ADDRESS,
            [
                _period(state_code="US_TN", person_id=1, raw_text="MEDIUM-PRO-MIS"),
                _period(
                    state_code="US_TN", person_id=2, raw_text="LOW|PROBATION|PROB_MISD"
                ),
                _period(
                    state_code="US_TN", person_id=3, raw_text="LOW|PROBATION|PROB_FEL"
                ),
                _period(state_code="US_TN", person_id=4, raw_text="LOW|PROBATION|NONE"),
                _period(
                    state_code="US_XX", person_id=5, raw_text="LOW|PROBATION|PROB_MISD"
                ),
            ],
        )
        self.run_query_test(
            f"""
            SELECT * EXCEPT (reason), TO_JSON_STRING(reason) AS reason
            FROM ({VIEW_BUILDER.build().view_query})
            ORDER BY person_id
            """,
            expected_result=[
                {
                    "state_code": "US_TN",
                    "person_id": 1,
                    "start_date": date(2026, 11, 20),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"supervision_type_raw_text":["MEDIUM-PRO-MIS"]}',
                    "reason_v2": {"supervision_type_raw_text": ["MEDIUM-PRO-MIS"]},
                },
                {
                    "state_code": "US_TN",
                    "person_id": 2,
                    "start_date": date(2026, 11, 20),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"supervision_type_raw_text":["LOW|PROBATION|PROB_MISD"]}',
                    "reason_v2": {
                        "supervision_type_raw_text": ["LOW|PROBATION|PROB_MISD"]
                    },
                },
            ],
        )
