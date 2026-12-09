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
"""Tests for the US_IX_HAS_SEX_OFFENDER_ALERT criterion view."""

from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_ix.has_sex_offender_alert import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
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


class HasSexOffenderAlertTest(BigQueryEmulatorTestCase):
    """Tests for the US_IX_HAS_SEX_OFFENDER_ALERT criterion view"""

    def setUp(self) -> None:
        super().setUp()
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
            [
                {"AlertId": "61", "AlertDesc": "Supervise as Sex offender"},
                {"AlertId": "62", "AlertDesc": "Sex Offender Registration Required"},
                {"AlertId": "106", "AlertDesc": "Escape Risk"},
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
        self.load_rows_into_table(
            _STATE_PERSON_EXTERNAL_ID_ADDRESS,
            [
                {
                    "state_code": "US_IX",
                    "person_id": person_id,
                    "external_id": f"DOC{person_id}",
                    "id_type": "US_IX_DOC",
                }
                for person_id in (1, 2, 3)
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

    def test_sex_offender_alerts_meet_criterion_and_other_alerts_do_not(self) -> None:
        """Person 1 has an open registration alert, person 2 had a supervise-as-sex-
        offender alert that ended, and person 3 has an unrelated alert."""
        self.load_rows_into_table(
            _OFFENDER_ALERT_ADDRESS,
            [
                {
                    "OffenderId": "DOC1",
                    "AlertId": "62",
                    "StartDate": "2014-08-02 00:00:00",
                    "EndDate": None,
                },
                {
                    "OffenderId": "DOC2",
                    "AlertId": "61",
                    "StartDate": "2019-03-11 00:00:00",
                    "EndDate": "2023-06-30 00:00:00",
                },
                {
                    "OffenderId": "DOC3",
                    "AlertId": "106",
                    "StartDate": "2021-01-05 00:00:00",
                    "EndDate": None,
                },
            ],
        )
        self._run_criterion_query_test(
            expected_result=[
                {
                    "state_code": "US_IX",
                    "person_id": 1,
                    "start_date": date(2014, 8, 2),
                    "end_date": None,
                    "meets_criteria": True,
                    "reason": '{"latest_alert_descriptions":"Sex Offender Registration Required","latest_alert_ids":"62"}',
                    "reason_v2": {
                        "latest_alert_descriptions": "Sex Offender Registration Required",
                        "latest_alert_ids": "62",
                    },
                },
                {
                    "state_code": "US_IX",
                    "person_id": 2,
                    "start_date": date(2019, 3, 11),
                    "end_date": date(2023, 6, 30),
                    "meets_criteria": True,
                    "reason": '{"latest_alert_descriptions":"Supervise as Sex offender","latest_alert_ids":"61"}',
                    "reason_v2": {
                        "latest_alert_descriptions": "Supervise as Sex offender",
                        "latest_alert_ids": "61",
                    },
                },
            ]
        )
