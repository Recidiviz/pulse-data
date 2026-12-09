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
"""Tests the US_MI custody level change completion events built by
custody_level_change_2026_policy_completed_view_builder."""
from datetime import date

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.calculator.query.state.views.classification.classification_assessment_event_big_query_view_builder import (
    classification_assessment_event_schema,
)
from recidiviz.task_eligibility.completion_events.state_specific.us_mi import (
    custody_level_downgrade_2026_policy,
    custody_level_upgrade_2026_policy,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

_INITIAL_ADDRESS = BigQueryAddress(
    dataset_id="classification_assessment_events_us_mi",
    table_id="initial_materialized",
)
_REVIEW_ADDRESS = BigQueryAddress(
    dataset_id="classification_assessment_events_us_mi",
    table_id="review_materialized",
)
_INITIAL_2026_POLICY_ADDRESS = BigQueryAddress(
    dataset_id="classification_assessment_events_us_mi",
    table_id="initial_2026_policy_materialized",
)
_REVIEW_2026_POLICY_ADDRESS = BigQueryAddress(
    dataset_id="classification_assessment_events_us_mi",
    table_id="review_2026_policy_materialized",
)
_ASSESSMENT_EVENTS_SCHEMA = [
    column.as_schema_field() for column in classification_assessment_event_schema()
]

_CUSTODY_LEVEL_SESSIONS_ADDRESS = BigQueryAddress(
    dataset_id="sessions", table_id="custody_level_sessions_materialized"
)
_CUSTODY_LEVEL_SESSIONS_SCHEMA = [
    bigquery.SchemaField("state_code", "STRING"),
    bigquery.SchemaField("person_id", "INTEGER"),
    bigquery.SchemaField("start_date", "DATE"),
    bigquery.SchemaField("custody_upgrade", "INTEGER"),
    bigquery.SchemaField("custody_downgrade", "INTEGER"),
]


class TestCustodyLevelChange2026PolicyCompletedViewBuilder(BigQueryEmulatorTestCase):
    """Tests the US_MI custody level upgrade and downgrade 2026 policy completion
    events."""

    def setUp(self) -> None:
        super().setUp()
        for view_builder in [
            custody_level_upgrade_2026_policy.VIEW_BUILDER,
            custody_level_downgrade_2026_policy.VIEW_BUILDER,
        ]:
            self.assertSetEqual(
                view_builder.build().parent_tables,
                {
                    _INITIAL_ADDRESS,
                    _REVIEW_ADDRESS,
                    _INITIAL_2026_POLICY_ADDRESS,
                    _REVIEW_2026_POLICY_ADDRESS,
                    _CUSTODY_LEVEL_SESSIONS_ADDRESS,
                },
            )
        for address in [
            _INITIAL_ADDRESS,
            _REVIEW_ADDRESS,
            _INITIAL_2026_POLICY_ADDRESS,
            _REVIEW_2026_POLICY_ADDRESS,
        ]:
            self.create_mock_table(address, _ASSESSMENT_EVENTS_SCHEMA)
        self.create_mock_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS, _CUSTODY_LEVEL_SESSIONS_SCHEMA
        )

    def test_change_after_2026_policy_screen_fires(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_change_after_initial_2026_policy_screen_fires(self) -> None:
        self.load_rows_into_table(
            _INITIAL_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_change_after_pre_2026_policy_screen_does_not_fire(self) -> None:
        self.load_rows_into_table(
            _REVIEW_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )

    def test_only_latest_screen_before_change_counts(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 1),
                    "classification_date": date(2026, 12, 1),
                    "classification_decision_date": date(2026, 12, 1),
                    "assessment_due_date": date(2027, 12, 1),
                },
            ],
        )
        self.load_rows_into_table(
            _REVIEW_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 11,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        # The 12-05 pre-2026-policy screen is the latest before the downgrade, so the
        # earlier 2026 policy screen does not make it a 2026 policy downgrade.
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )

    def test_screen_on_day_of_change_counts(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 10),
                    "classification_date": date(2026, 12, 10),
                    "classification_decision_date": date(2026, 12, 10),
                    "assessment_due_date": date(2027, 12, 10),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 10),
                },
            ],
        )

    def test_2026_policy_screen_wins_same_day_tie(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _REVIEW_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 11,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        # The pre-2026-policy screen has the higher assessment_id, but the 2026 policy
        # screen on the same date still makes this a 2026 policy downgrade.
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_screen_after_change_is_ignored(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 15),
                    "classification_date": date(2026, 12, 15),
                    "classification_decision_date": date(2026, 12, 15),
                    "assessment_due_date": date(2027, 12, 15),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )

    def test_change_with_no_prior_screen_does_not_fire(self) -> None:
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )

    def test_custody_change_column_selects_direction(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 1,
                    "custody_downgrade": 0,
                },
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 20),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_upgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_change_on_last_day_of_window_fires(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                # 45 days after the screen.
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2027, 1, 19),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_change_after_window_does_not_fire(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                # 46 days after the screen.
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2027, 1, 20),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )

    def test_multiple_changes_after_one_screen_fire_once(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 10),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 18),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "completion_event_date": date(2026, 12, 5),
                },
            ],
        )

    def test_later_pre_2026_policy_screen_blocks_change_within_window(self) -> None:
        self.load_rows_into_table(
            _REVIEW_2026_POLICY_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 10,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 5),
                    "classification_date": date(2026, 12, 5),
                    "classification_decision_date": date(2026, 12, 5),
                    "assessment_due_date": date(2027, 12, 5),
                },
            ],
        )
        self.load_rows_into_table(
            _REVIEW_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "assessment_id": 11,
                    "assessment_class": "RISK",
                    "assessment_type": "MI_SECURITY_CLASS",
                    "assessment_date": date(2026, 12, 20),
                    "classification_date": date(2026, 12, 20),
                    "classification_decision_date": date(2026, 12, 20),
                    "assessment_due_date": date(2027, 12, 20),
                },
            ],
        )
        self.load_rows_into_table(
            _CUSTODY_LEVEL_SESSIONS_ADDRESS,
            [
                {
                    "state_code": "US_MI",
                    "person_id": 1,
                    "start_date": date(2026, 12, 30),
                    "custody_upgrade": 0,
                    "custody_downgrade": 1,
                },
            ],
        )
        # The downgrade is within 45 days of the 2026 policy screen, but the
        # pre-2026-policy screen on 12-20 is the latest one before it.
        self.run_query_test(
            custody_level_downgrade_2026_policy.VIEW_BUILDER.build().view_query,
            expected_result=[],
        )
