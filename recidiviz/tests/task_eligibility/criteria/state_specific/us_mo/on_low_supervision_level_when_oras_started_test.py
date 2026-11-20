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
"""Unit tests for on_low_supervision_level_when_oras_started.py"""
from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.task_eligibility.criteria.state_specific.us_mo.on_low_supervision_level_when_oras_started import (
    VIEW_BUILDER,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_SUPER_SESSIONS_ADDRESS = BigQueryAddress(
    dataset_id="sessions",
    table_id="prioritized_supervision_super_sessions_materialized",
)
_SUPER_SESSIONS_SCHEMA = [
    bigquery.SchemaField("state_code", "STRING"),
    bigquery.SchemaField("person_id", "INTEGER"),
    bigquery.SchemaField("start_date", "DATE"),
    bigquery.SchemaField("end_date_exclusive", "DATE"),
]

_LEVEL_SESSIONS_ADDRESS = BigQueryAddress(
    dataset_id="sessions",
    table_id="supervision_level_raw_text_sessions_materialized",
)
_LEVEL_SESSIONS_SCHEMA = [
    bigquery.SchemaField("state_code", "STRING"),
    bigquery.SchemaField("person_id", "INTEGER"),
    bigquery.SchemaField("start_date", "DATE"),
    bigquery.SchemaField("end_date_exclusive", "DATE"),
    bigquery.SchemaField("supervision_level_raw_text", "STRING"),
]


class TestOnLowSupervisionLevelWhenOrasStartedViewBuilder(BigQueryEmulatorTestCase):
    """Tests that the criterion covers a client's whole supervision super session
    when they were on low supervision (LV1, NOI or OOI) on 2019-06-23, the day
    before ORAS went live, and nothing otherwise."""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(
            address=_SUPER_SESSIONS_ADDRESS, schema=_SUPER_SESSIONS_SCHEMA
        )
        self.create_mock_table(
            address=_LEVEL_SESSIONS_ADDRESS, schema=_LEVEL_SESSIONS_SCHEMA
        )

    def test_only_low_supervision_level_on_day_before_go_live_counts(self) -> None:
        # The three people differ only in their level on 2019-06-23: LV1, OOI,
        # and LV2. All three move to OII in 2021, which doesn't end the exemption.
        self.load_rows_into_table(
            _SUPER_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": None,
                },
                {
                    "state_code": "US_MO",
                    "person_id": 2,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": None,
                },
                {
                    "state_code": "US_MO",
                    "person_id": 3,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": None,
                },
            ],
        )
        self.load_rows_into_table(
            _LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": date(2021, 3, 1),
                    "supervision_level_raw_text": "LV1",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2021, 3, 1),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "OII",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 2,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": date(2021, 3, 1),
                    "supervision_level_raw_text": "OOI",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 2,
                    "start_date": date(2021, 3, 1),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "OII",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 3,
                    "start_date": date(2015, 2, 19),
                    "end_date_exclusive": date(2021, 3, 1),
                    "supervision_level_raw_text": "LV2",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 3,
                    "start_date": date(2021, 3, 1),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "OII",
                },
            ],
        )
        self.run_query_test(
            f"""
            SELECT person_id, start_date, end_date, meets_criteria,
                JSON_VALUE(reason, '$.supervision_start_date') AS supervision_start_date,
                JSON_VALUE(reason, '$.level_when_oras_started') AS level_when_oras_started
            FROM ({VIEW_BUILDER.build().view_query})
            """,
            expected_result=[
                {
                    "person_id": 1,
                    "start_date": date(2015, 2, 19),
                    "end_date": None,
                    "meets_criteria": True,
                    "supervision_start_date": "2015-02-19",
                    "level_when_oras_started": "LV1",
                },
                {
                    "person_id": 2,
                    "start_date": date(2015, 2, 19),
                    "end_date": None,
                    "meets_criteria": True,
                    "supervision_start_date": "2015-02-19",
                    "level_when_oras_started": "OOI",
                },
            ],
        )

    def test_super_session_starting_on_go_live_date_does_not_count(self) -> None:
        # person_id=1 starts supervision on 2019-06-23, the day before go-live;
        # person_id=2 starts on 2019-06-24, the go-live date itself.
        self.load_rows_into_table(
            _SUPER_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2019, 6, 23),
                    "end_date_exclusive": None,
                },
                {
                    "state_code": "US_MO",
                    "person_id": 2,
                    "start_date": date(2019, 6, 24),
                    "end_date_exclusive": None,
                },
            ],
        )
        self.load_rows_into_table(
            _LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2019, 6, 23),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "NOI",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 2,
                    "start_date": date(2019, 6, 24),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "NOI",
                },
            ],
        )
        self.run_query_test(
            f"""
            SELECT person_id, start_date, end_date, meets_criteria,
                JSON_VALUE(reason, '$.supervision_start_date') AS supervision_start_date,
                JSON_VALUE(reason, '$.level_when_oras_started') AS level_when_oras_started
            FROM ({VIEW_BUILDER.build().view_query})
            """,
            expected_result=[
                {
                    "person_id": 1,
                    "start_date": date(2019, 6, 23),
                    "end_date": None,
                    "meets_criteria": True,
                    "supervision_start_date": "2019-06-23",
                    "level_when_oras_started": "NOI",
                },
            ],
        )

    def test_only_super_session_ongoing_at_go_live_counts(self) -> None:
        # person_id=1's first super session ends on the go-live date (exclusive),
        # so it was ongoing on 2019-06-23 and counts; their next super session,
        # which starts after go-live, does not.
        self.load_rows_into_table(
            _SUPER_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2016, 5, 2),
                    "end_date_exclusive": date(2019, 6, 24),
                },
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2022, 1, 10),
                    "end_date_exclusive": None,
                },
            ],
        )
        self.load_rows_into_table(
            _LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2016, 5, 2),
                    "end_date_exclusive": date(2019, 6, 24),
                    "supervision_level_raw_text": "LV1",
                },
                {
                    "state_code": "US_MO",
                    "person_id": 1,
                    "start_date": date(2022, 1, 10),
                    "end_date_exclusive": None,
                    "supervision_level_raw_text": "LV1",
                },
            ],
        )
        self.run_query_test(
            f"""
            SELECT person_id, start_date, end_date, meets_criteria,
                JSON_VALUE(reason, '$.supervision_start_date') AS supervision_start_date,
                JSON_VALUE(reason, '$.level_when_oras_started') AS level_when_oras_started
            FROM ({VIEW_BUILDER.build().view_query})
            """,
            expected_result=[
                {
                    "person_id": 1,
                    "start_date": date(2016, 5, 2),
                    "end_date": date(2019, 6, 24),
                    "meets_criteria": True,
                    "supervision_start_date": "2016-05-02",
                    "level_when_oras_started": "LV1",
                },
            ],
        )
