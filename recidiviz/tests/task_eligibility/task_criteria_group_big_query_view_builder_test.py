# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
"""Tests for task_criteria_group_big_query_view_builder.py classes."""
import unittest
from datetime import date
from typing import Any, Dict, List

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_utils import schema_field_for_type
from recidiviz.calculator.query.sessions_query_fragments import (
    create_sub_sessions_with_attributes,
)
from recidiviz.calculator.query.state.views.tasks.contact_type import ContactType
from recidiviz.common.constants.states import StateCode
from recidiviz.task_eligibility.inverted_task_criteria_big_query_view_builder import (
    StateSpecificInvertedTaskCriteriaBigQueryViewBuilder,
)
from recidiviz.task_eligibility.reasons_field import ReasonsField
from recidiviz.task_eligibility.task_criteria_big_query_view_builder import (
    StateAgnosticTaskCriteriaBigQueryViewBuilder,
    StateSpecificTaskCriteriaBigQueryViewBuilder,
    TaskCriteriaBigQueryViewBuilder,
)
from recidiviz.task_eligibility.task_criteria_group_big_query_view_builder import (
    StateAgnosticTaskCriteriaGroupBigQueryViewBuilder,
    StateSpecificTaskCriteriaGroupBigQueryViewBuilder,
    TaskCriteriaGroupLogicType,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)

CRITERIA_1_STATE_AGNOSTIC = StateAgnosticTaskCriteriaBigQueryViewBuilder(
    criteria_name="MY_STATE_AGNOSTIC_CRITERIA",
    description="A state-agnostic criteria",
    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.my_sessions_materialized`",
    meets_criteria_default=True,
    reasons_fields=[],
)

CRITERIA_2_STATE_AGNOSTIC = StateAgnosticTaskCriteriaBigQueryViewBuilder(
    criteria_name="ANOTHER_STATE_AGNOSTIC_CRITERIA",
    description="Another state-agnostic criteria",
    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
    meets_criteria_default=False,
    reasons_fields=[
        ReasonsField(
            name="fees_owed",
            type=bigquery.enums.StandardSqlTypeNames.FLOAT64,
            description="Amount of fees owed",
        ),
    ],
)

CRITERIA_3_STATE_SPECIFIC = StateSpecificTaskCriteriaBigQueryViewBuilder(
    criteria_name="US_HI_CRITERIA_3",
    description="A criteria for HI residents",
    state_code=StateCode.US_HI,
    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized` "
    "WHERE state_code = 'US_HI'",
    meets_criteria_default=True,
    reasons_fields=[],
)

CRITERIA_4_STATE_SPECIFIC = StateSpecificTaskCriteriaBigQueryViewBuilder(
    criteria_name="US_KY_CRITERIA_4",
    description="A criteria for KY residents",
    state_code=StateCode.US_KY,
    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized` "
    "WHERE state_code = 'US_KY'",
    meets_criteria_default=False,
    reasons_fields=[
        ReasonsField(
            name="violations",
            type=bigquery.enums.StandardSqlTypeNames.FLOAT64,
            description="Number of violations",
        ),
        ReasonsField(
            name="latest_violation_date",
            type=bigquery.enums.StandardSqlTypeNames.DATE,
            description="Latest violation date",
        ),
    ],
)

CRITERIA_5_STATE_SPECIFIC = StateSpecificTaskCriteriaBigQueryViewBuilder(
    criteria_name="US_KY_CRITERIA_5",
    description="Another criteria for KY residents",
    state_code=StateCode.US_KY,
    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.drug_tests` "
    "WHERE state_code = 'US_KY'",
    meets_criteria_default=True,
    reasons_fields=[
        ReasonsField(
            name="fees_owed",
            type=bigquery.enums.StandardSqlTypeNames.FLOAT64,
            description="Amount of fees owed",
        ),
        ReasonsField(
            name="offense_types",
            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
            description="Offense types that person is serving",
        ),
    ],
)


class TestTaskCriteriaGroupBigQueryViewBuilder(BigQueryEmulatorTestCase):
    """Tests for task_criteria_group_big_query_view_builder.py classes."""

    maxDiff = None

    def _load_data_for_criteria_view(
        self,
        criteria_view_builder: TaskCriteriaBigQueryViewBuilder,
        criteria_data: List[Dict[str, Any]],
    ) -> None:
        self.create_mock_table(
            address=criteria_view_builder.table_for_query,
            schema=[
                schema_field_for_type("state_code", str),
                schema_field_for_type("person_id", int),
                schema_field_for_type("start_date", date),
                schema_field_for_type("end_date", date),
                schema_field_for_type("meets_criteria", bool),
                bigquery.SchemaField(
                    "reason",
                    field_type=bigquery.enums.StandardSqlTypeNames.JSON.value,
                    mode="NULLABLE",
                ),
                bigquery.SchemaField(
                    "reason_v2",
                    field_type=bigquery.enums.StandardSqlTypeNames.JSON.value,
                    mode="NULLABLE",
                ),
            ],
        )
        self.load_rows_into_table(
            address=criteria_view_builder.table_for_query,
            data=criteria_data,
        )

    def test_and_criteria_group_state_agnostic(self) -> None:
        """Checks a standard AND group between two state-agnostic criteria"""
        criteria_group = StateAgnosticTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.AND,
            criteria_name="CRITERIA_1_AND_CRITERIA_2",
            sub_criteria_list=[CRITERIA_1_STATE_AGNOSTIC, CRITERIA_2_STATE_AGNOSTIC],
            allowed_duplicate_reasons_keys=[],
        )

        # Check that the state-agnostic criteria is stored in the general criteria dataset
        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_general",
                table_id="criteria_1_and_criteria_2_materialized",
            ),
        )

        # Check that meets_criteria_default is True if and only if all sub-criteria are True
        self.assertEqual(criteria_group.meets_criteria_default, False)

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using AND logic:
 - MY_STATE_AGNOSTIC_CRITERIA: A state-agnostic criteria
 - ANOTHER_STATE_AGNOSTIC_CRITERIA: Another state-agnostic criteria"""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        expected_reasons_field_names = ["fees_owed"]
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, expected_reasons_field_names)

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_1_STATE_AGNOSTIC,
            criteria_data=[
                {
                    "state_code": "US_XX",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {},
                    "reason_v2": {},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_2_STATE_AGNOSTIC,
            criteria_data=[
                {
                    "state_code": "US_XX",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 7),
                    "end_date": date(2024, 1, 31),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 45},
                    "reason_v2": {"fees_owed": 45},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                # Criteria 1 is True, Criteria 2 is missing (default False), Group is False
                {
                    "state_code": "US_XX",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 7),
                    "meets_criteria": False,
                    "reason": {"fees_owed": None},
                    "reason_v2": {"fees_owed": None},
                },
                # Collapsed True span:
                # 1/7-1/20: Criteria 1 is True, Criteria 2 is True, Group is True
                # 1/20-1/31: Criteria 1 is missing (default True), Criteria 2 is True, Group is True
                {
                    "state_code": "US_XX",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 7),
                    "end_date": date(2024, 1, 31),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 45},
                    "reason_v2": {"fees_owed": 45},
                },
            ],
        )

    def test_criteria_group_state_specific_same_state(self) -> None:
        """Checks a standard OR group between two state-specific criteria from the same state"""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_CRITERIA_4_AND_CRITERIA_5",
            sub_criteria_list=[CRITERIA_4_STATE_SPECIFIC, CRITERIA_5_STATE_SPECIFIC],
            allowed_duplicate_reasons_keys=[],
        )
        # Check that a group with two state-specific criteria from one state returns a state_code
        self.assertEqual(criteria_group.state_code, StateCode.US_KY)

        # Check that the state-specific criteria is stored in the right state criteria dataset
        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_us_ky",
                table_id="criteria_4_and_criteria_5_materialized",
            ),
        )

        # Check that meets_criteria_default is True if any sub-criteria are True
        self.assertEqual(criteria_group.meets_criteria_default, True)

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using OR logic:
 - US_KY_CRITERIA_4: A criteria for KY residents
 - US_KY_CRITERIA_5: Another criteria for KY residents"""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        expected_reasons_field_names = [
            "fees_owed",
            "latest_violation_date",
            "offense_types",
            "violations",
        ]
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, expected_reasons_field_names)

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_4_STATE_SPECIFIC,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"violations": 1.0, "latest_violation_date": None},
                    "reason_v2": {"violations": 1.0, "latest_violation_date": None},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_5_STATE_SPECIFIC,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 7),
                    "end_date": date(2024, 1, 31),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 45, "offense_types": ["A", "B"]},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                # Criteria 1 is False, Criteria 2 is missing (default True), Group is True
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 7),
                    "meets_criteria": True,
                    "reason": {
                        "fees_owed": None,
                        "latest_violation_date": None,
                        "offense_types": None,
                        "violations": 1,
                    },
                    "reason_v2": {
                        "fees_owed": None,
                        "latest_violation_date": None,
                        "offense_types": None,
                        "violations": 1,
                    },
                },
                # Criteria 1 is False, Criteria 2 is False, Group is False
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 7),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {
                        "fees_owed": 45,
                        "latest_violation_date": None,
                        "offense_types": ["A", "B"],
                        "violations": 1,
                    },
                    "reason_v2": {
                        "fees_owed": 45,
                        "latest_violation_date": None,
                        "offense_types": ["A", "B"],
                        "violations": 1,
                    },
                },
                # Criteria 1 is missing (default False), Criteria 2 is False, Group is False
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 20),
                    "end_date": date(2024, 1, 31),
                    "meets_criteria": False,
                    "reason": {
                        "fees_owed": 45,
                        "latest_violation_date": None,
                        "offense_types": ["A", "B"],
                        "violations": None,
                    },
                    "reason_v2": {
                        "fees_owed": 45,
                        "latest_violation_date": None,
                        "offense_types": ["A", "B"],
                        "violations": None,
                    },
                },
            ],
        )

    def test_criteria_group_state_specific_and_state_agnostic_no_reasons(self) -> None:
        """Checks AND group between a state-specific and a state-agnostic criteria"""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.AND,
            criteria_name="US_HI_CRITERIA_1_AND_CRITERIA_3",
            sub_criteria_list=[CRITERIA_1_STATE_AGNOSTIC, CRITERIA_3_STATE_SPECIFIC],
            allowed_duplicate_reasons_keys=[],
        )
        # Check that a group with one state-specific and one state-agnostic criteria returns a state_code
        self.assertEqual(criteria_group.state_code, StateCode.US_HI)

        # Check that the state-specific criteria is stored in the right state criteria dataset
        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_us_hi",
                table_id="criteria_1_and_criteria_3_materialized",
            ),
        )

        # Check that meets_criteria_default is True if and only if all sub-criteria are True
        self.assertEqual(criteria_group.meets_criteria_default, True)

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using AND logic:
 - MY_STATE_AGNOSTIC_CRITERIA: A state-agnostic criteria
 - US_HI_CRITERIA_3: A criteria for HI residents"""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, [])

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_1_STATE_AGNOSTIC,
            criteria_data=[
                {
                    "state_code": "US_XX",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {},
                    "reason_v2": {},
                },
                {
                    "state_code": "US_HI",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {},
                    "reason_v2": {},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_3_STATE_SPECIFIC,
            criteria_data=[
                {
                    "state_code": "US_HI",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {},
                    "reason_v2": {},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                # All rows for other states are dropped
                {
                    "state_code": "US_HI",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {},
                    "reason_v2": {},
                },
            ],
        )

    def test_criteria_group_state_specific_and_state_agnostic_with_duplicate_reasons(
        self,
    ) -> None:
        """Checks AND group between a state-specific and a state-agnostic criteria having overlapping reasons"""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.AND,
            criteria_name="US_KY_CRITERIA_2_AND_CRITERIA_5",
            sub_criteria_list=[CRITERIA_2_STATE_AGNOSTIC, CRITERIA_5_STATE_SPECIFIC],
            allowed_duplicate_reasons_keys=["fees_owed"],
        )
        # Check that a group with one state-specific and one state-agnostic criteria returns a state_code
        self.assertEqual(criteria_group.state_code, StateCode.US_KY)

        # Check that the state-specific criteria is stored in the right state criteria dataset
        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_us_ky",
                table_id="criteria_2_and_criteria_5_materialized",
            ),
        )

        # Check that meets_criteria_default is True if and only if all sub-criteria are True
        self.assertEqual(criteria_group.meets_criteria_default, False)

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using AND logic:
 - ANOTHER_STATE_AGNOSTIC_CRITERIA: Another state-agnostic criteria
 - US_KY_CRITERIA_5: Another criteria for KY residents"""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        expected_reasons_field_names = ["fees_owed", "offense_types"]
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, expected_reasons_field_names)

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_2_STATE_AGNOSTIC,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45},
                    "reason_v2": {"fees_owed": 45},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_5_STATE_SPECIFIC,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 25, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 25, "offense_types": ["A", "B"]},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                # The MAX value is picked across criteria for the "fees_owed" reason
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 45, "offense_types": ["A", "B"]},
                },
            ],
        )

    def test_criteria_group_state_specific_and_state_agnostic_duplicate_reasons_missing_state(
        self,
    ) -> None:
        """Checks that OR group between a state-specific and a state-agnostic criteria having overlapping reasons
        with a missing exemption for duplicate keys throws an error"""

        with self.assertRaisesRegex(
            ValueError,
            r"Found reason fields with name \[fees_owed\] in multiple sub-criteria of "
            r"criteria group \[CRITERIA_2_OR_CRITERIA_5\]: "
            r"ANOTHER_STATE_AGNOSTIC_CRITERIA, US_KY_CRITERIA_5.",
        ):
            _ = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.OR,
                criteria_name="CRITERIA_2_OR_CRITERIA_5",
                sub_criteria_list=[
                    CRITERIA_2_STATE_AGNOSTIC,
                    CRITERIA_5_STATE_SPECIFIC,
                ],
                allowed_duplicate_reasons_keys=[],
            )

    def test_criteria_group_duplicate_array_reasons(
        self,
    ) -> None:
        """Checks that OR group with duplicate keys with type ARRAY throws an error when no aggregation function set"""

        with self.assertRaisesRegex(
            ValueError,
            r"Found ARRAY type reason fields with the name \[offense_types\] in multiple "
            r"sub-criteria of criteria group \[CRITERIA_WITH_DUPLICATE_ARRAY_REASONS\]: "
            r"US_KY_CRITERIA_5, CRITERIA_WITH_ARRAY_2.",
        ):
            _ = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.OR,
                criteria_name="CRITERIA_WITH_DUPLICATE_ARRAY_REASONS",
                sub_criteria_list=[
                    CRITERIA_5_STATE_SPECIFIC,
                    StateAgnosticTaskCriteriaBigQueryViewBuilder(
                        criteria_name="CRITERIA_WITH_ARRAY_2",
                        description="Another state-agnostic criteria with array reasons",
                        criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
                        meets_criteria_default=False,
                        reasons_fields=[
                            ReasonsField(
                                name="offense_types",
                                type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                                description="Offense types that person is serving",
                            ),
                        ],
                    ),
                ],
                allowed_duplicate_reasons_keys=["offense_types"],
            )

    def test_criteria_group_duplicate_array_reasons_with_aggregators(
        self,
    ) -> None:
        """Checks that groups with duplicate array keys are allowed if an override is set"""

        criteria_query = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_CRITERIA_WITH_DUPLICATE_ARRAY_REASONS",
            sub_criteria_list=[
                StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
                    sub_criteria=CRITERIA_5_STATE_SPECIFIC
                ),
                StateAgnosticTaskCriteriaBigQueryViewBuilder(
                    criteria_name="CRITERIA_WITH_ARRAY_2",
                    description="Another state-agnostic criteria with array reasons",
                    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
                    meets_criteria_default=False,
                    reasons_fields=[
                        ReasonsField(
                            name="offense_types",
                            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                            description="Offense types that person is serving",
                        ),
                    ],
                ),
            ],
            allowed_duplicate_reasons_keys=["offense_types"],
            reasons_aggregate_function_override={"offense_types": "ARRAY_CONCAT_AGG"},
        )
        expected_query_template = f"""
WITH criteria_query_base AS (

WITH unioned_criteria AS (
    SELECT *, "US_KY_NOT_CRITERIA_5" AS criteria_name,
    FROM `{{project_id}}.task_eligibility_criteria_us_ky.not_criteria_5_materialized`
    UNION ALL
    SELECT *, "CRITERIA_WITH_ARRAY_2" AS criteria_name,
    FROM `{{project_id}}.task_eligibility_criteria_general.criteria_with_array_2_materialized`
    WHERE state_code = "US_KY"
)
,
{create_sub_sessions_with_attributes("unioned_criteria", use_magic_date_end_dates=True)}
SELECT
    spans.state_code,
    spans.person_id,
    spans.start_date,
    IF(spans.end_date = "9999-12-31", NULL, spans.end_date) AS end_date,
    LOGICAL_OR(
        -- Use the `meets_criteria_default` if the sub-criteria doesn't overlap this sub-session
        COALESCE(criteria.meets_criteria, all_criteria.meets_criteria_default)
    ) AS meets_criteria,
    TO_JSON(STRUCT(MAX(SAFE_CAST(JSON_VALUE(reason_v2, '$.fees_owed') AS FLOAT64)) AS fees_owed, ARRAY_CONCAT_AGG(JSON_VALUE_ARRAY(reason_v2, '$.offense_types')) AS offense_types)) AS reason,
    MAX(SAFE_CAST(JSON_VALUE(reason_v2, '$.fees_owed') AS FLOAT64)) AS fees_owed, ARRAY_CONCAT_AGG(JSON_VALUE_ARRAY(reason_v2, '$.offense_types')) AS offense_types,
-- Start with the DISTINCT sub-sessions where at least 1 sub-criteria is non-null
FROM (
    SELECT DISTINCT
        state_code, person_id, start_date, end_date
    FROM sub_sessions_with_attributes
) AS spans,
-- Unnest every sub-criteria in the group so there is 1 row for each sub-criteria
-- per sub-session, along with the associated sub-criteria `meets_criteria_default` value
UNNEST
    ([
        STRUCT(
            "US_KY_NOT_CRITERIA_5" AS criteria_name,
            False AS meets_criteria_default
        ),
        STRUCT(
            "CRITERIA_WITH_ARRAY_2" AS criteria_name,
            False AS meets_criteria_default
        )
    ]) all_criteria
-- Left join all the sub-criteria sub-sessions back in to hydrate the `meets_criteria` column
-- and the reasons fields for cases where the sub-criteria overlaps each sub-session
LEFT JOIN
    sub_sessions_with_attributes AS criteria
USING
    (state_code, person_id, start_date, end_date, criteria_name)
GROUP BY 1, 2, 3, 4
)
,
_pre_sessionized AS
(
SELECT
    state_code,
    person_id,
    start_date,
    end_date,
    meets_criteria,
    reason,
    TO_JSON(STRUCT(
        fees_owed,
        offense_types
    )) AS reason_v2,
FROM
    criteria_query_base
)
,
_aggregated AS
(

SELECT
    person_id, state_code,
    -- Recalculate session-ids after aggregation
    ROW_NUMBER() OVER (
        PARTITION BY person_id, state_code 
        ORDER BY start_date, IFNULL(end_date, "9999-12-31"),CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2)
    ) AS session_id,
    date_gap_id,
    start_date,
    end_date,
    meets_criteria, reason, reason_v2
FROM (
    SELECT
        person_id, state_code,
        session_id,
        date_gap_id,
        MIN(start_date) OVER w AS start_date,
        IF(MAX(end_date) OVER w = "9999-12-31", NULL, MAX(end_date) OVER w) AS end_date,
        meets_criteria, reason, reason_v2
    FROM
        (
        SELECT 
            *,
            SUM(IF(session_boundary, 1, 0)) OVER (PARTITION BY person_id, state_code,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2) ORDER BY start_date, IFNULL(end_date, "9999-12-31")) AS session_id,
            SUM(IF(date_gap, 1, 0)) OVER (PARTITION BY person_id, state_code ORDER BY start_date, IFNULL(end_date, "9999-12-31")) AS date_gap_id,
        FROM
            (
            SELECT
                person_id, state_code,
                start_date,
                IFNULL(end_date, "9999-12-31") AS end_date,
                -- Define a session boundary if there is no prior adjacent span with the same attribute columns
                COALESCE(LAG(end_date) OVER (PARTITION BY person_id, state_code,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2) ORDER BY start_date, IFNULL(end_date, "9999-12-31")) != start_date, TRUE) AS session_boundary,
                -- Define a date gap if there is no prior adjacent span, regardless of attribute columns
                COALESCE(LAG(end_date) OVER (PARTITION BY person_id, state_code ORDER BY start_date, IFNULL(end_date, "9999-12-31")) != start_date, TRUE) AS date_gap,
                meets_criteria, reason, reason_v2
            FROM _pre_sessionized
            )
        )
        -- TODO(goccy/go-zetasqlite#123): Workaround emulator unsupported QUALIFY without WHERE/HAVING/GROUP BY clause
        WHERE TRUE
        QUALIFY ROW_NUMBER() OVER w = 1
        WINDOW w AS (PARTITION BY person_id, state_code, session_id,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2))
    )

)
SELECT 
    state_code,
    person_id,
    CAST(start_date AS DATE) AS start_date,
    CAST(end_date AS DATE) AS end_date,
    meets_criteria,
    reason,
    reason_v2
FROM _aggregated
WHERE state_code = 'US_KY'
"""

        self.assertEqual(expected_query_template, criteria_query.view_query_template)

    def test_criteria_group_pick_latest_by(self) -> None:
        """Checks that reasons_aggregate_pick_latest_by emits a deterministic
        ARRAY_AGG(... ORDER BY <key> DESC, <value>)[SAFE_OFFSET(0)] expression that
        surfaces the value tied to the latest key field."""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_PICK_LATEST",
            sub_criteria_list=[
                CRITERIA_4_STATE_SPECIFIC,
                CRITERIA_5_STATE_SPECIFIC,
            ],
            reasons_aggregate_pick_latest_by={"violations": "latest_violation_date"},
        )
        self.assertIn(
            "ARRAY_AGG(SAFE_CAST(JSON_VALUE(reason_v2, '$.violations') AS FLOAT64) "
            "IGNORE NULLS ORDER BY "
            "SAFE_CAST(JSON_VALUE(reason_v2, '$.latest_violation_date') AS DATE) DESC, "
            "SAFE_CAST(JSON_VALUE(reason_v2, '$.violations') AS FLOAT64))"
            "[SAFE_OFFSET(0)] AS violations",
            criteria_group.view_query_template,
        )

    def test_criteria_group_pick_latest_by_invalid_key(self) -> None:
        """Checks that pick_latest_by referencing a key field that is not a reasons
        field raises a descriptive error."""
        with self.assertRaisesRegex(
            ValueError, r"key is not in the .* reasons fields list"
        ):
            StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.OR,
                criteria_name="US_KY_PICK_LATEST_BAD_KEY",
                sub_criteria_list=[
                    CRITERIA_4_STATE_SPECIFIC,
                    CRITERIA_5_STATE_SPECIFIC,
                ],
                reasons_aggregate_pick_latest_by={"violations": "nonexistent_date"},
            )

    def test_criteria_group_prefer_meets_criteria(self) -> None:
        """Checks that reasons_aggregate_prefer_meets_criteria aggregates over the
        sub-criteria that meet criteria first, falling back to all sub-criteria."""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_PREFER_MEETS_CRITERIA",
            sub_criteria_list=[
                CRITERIA_4_STATE_SPECIFIC,
                CRITERIA_5_STATE_SPECIFIC,
            ],
            reasons_aggregate_function_override={"latest_violation_date": "MIN"},
            reasons_aggregate_prefer_meets_criteria={"latest_violation_date"},
        )
        self.assertIn(
            "COALESCE("
            "MIN(IF(criteria.meets_criteria, "
            "SAFE_CAST(JSON_VALUE(reason_v2, '$.latest_violation_date') AS DATE), NULL)), "
            "MIN(SAFE_CAST(JSON_VALUE(reason_v2, '$.latest_violation_date') AS DATE))"
            ") AS latest_violation_date",
            criteria_group.view_query_template,
        )
        self.assertIn(
            "MAX(SAFE_CAST(JSON_VALUE(reason_v2, '$.violations') AS FLOAT64)) AS violations",
            criteria_group.view_query_template,
        )

    def test_criteria_group_prefer_meets_criteria_invalid_field(self) -> None:
        """Checks that preferring sub-criteria that meet criteria for a field that is
        not a reasons field raises a descriptive error."""
        with self.assertRaisesRegex(
            ValueError,
            r"Cannot prefer sub-criteria that meet criteria for reason \[nonexistent_date\]",
        ):
            StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.OR,
                criteria_name="US_KY_PREFER_MEETS_CRITERIA_BAD_FIELD",
                sub_criteria_list=[
                    CRITERIA_4_STATE_SPECIFIC,
                    CRITERIA_5_STATE_SPECIFIC,
                ],
                reasons_aggregate_prefer_meets_criteria={"nonexistent_date"},
            )

    def test_criteria_group_duplicate_array_reasons_with_aggregators_and_ordering_clause(
        self,
    ) -> None:
        """Checks that ordering clauses are inserted into aggregation queries when specified"""

        criteria_query = StateAgnosticTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="CRITERIA_WITH_DUPLICATE_ARRAY_REASONS",
            sub_criteria_list=[
                StateAgnosticTaskCriteriaBigQueryViewBuilder(
                    criteria_name="CRITERIA_WITH_ARRAY_1",
                    description="Some state-agnostic criteria with array reasons",
                    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
                    meets_criteria_default=False,
                    reasons_fields=[
                        ReasonsField(
                            name="array_field_one",
                            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                            description="Some array",
                        ),
                        ReasonsField(
                            name="array_field_two",
                            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                            description="Some other array",
                        ),
                    ],
                ),
                StateAgnosticTaskCriteriaBigQueryViewBuilder(
                    criteria_name="CRITERIA_WITH_ARRAY_2",
                    description="Another state-agnostic criteria with array reasons",
                    criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
                    meets_criteria_default=False,
                    reasons_fields=[
                        ReasonsField(
                            name="array_field_one",
                            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                            description="Some array",
                        ),
                        ReasonsField(
                            name="array_field_two",
                            type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                            description="Some other array",
                        ),
                    ],
                ),
            ],
            allowed_duplicate_reasons_keys=["array_field_one", "array_field_two"],
            reasons_aggregate_function_override={
                "array_field_one": "ARRAY_CONCAT_AGG",
                "array_field_two": "SOME_AGG_FUNC",
            },
            reasons_aggregate_function_use_ordering_clause={"array_field_one"},
        )
        expected_query_template = f"""
WITH criteria_query_base AS (

WITH unioned_criteria AS (
    SELECT *, "CRITERIA_WITH_ARRAY_1" AS criteria_name,
    FROM `{{project_id}}.task_eligibility_criteria_general.criteria_with_array_1_materialized`
    UNION ALL
    SELECT *, "CRITERIA_WITH_ARRAY_2" AS criteria_name,
    FROM `{{project_id}}.task_eligibility_criteria_general.criteria_with_array_2_materialized`
)
,
{create_sub_sessions_with_attributes("unioned_criteria", use_magic_date_end_dates=True)}
SELECT
    spans.state_code,
    spans.person_id,
    spans.start_date,
    IF(spans.end_date = "9999-12-31", NULL, spans.end_date) AS end_date,
    LOGICAL_OR(
        -- Use the `meets_criteria_default` if the sub-criteria doesn't overlap this sub-session
        COALESCE(criteria.meets_criteria, all_criteria.meets_criteria_default)
    ) AS meets_criteria,
    TO_JSON(STRUCT(ARRAY_CONCAT_AGG(JSON_VALUE_ARRAY(reason_v2, '$.array_field_one') ORDER BY ARRAY_TO_STRING(JSON_VALUE_ARRAY(reason_v2, '$.array_field_one'), ',')) AS array_field_one, SOME_AGG_FUNC(JSON_VALUE_ARRAY(reason_v2, '$.array_field_two')) AS array_field_two)) AS reason,
    ARRAY_CONCAT_AGG(JSON_VALUE_ARRAY(reason_v2, '$.array_field_one') ORDER BY ARRAY_TO_STRING(JSON_VALUE_ARRAY(reason_v2, '$.array_field_one'), ',')) AS array_field_one, SOME_AGG_FUNC(JSON_VALUE_ARRAY(reason_v2, '$.array_field_two')) AS array_field_two,
-- Start with the DISTINCT sub-sessions where at least 1 sub-criteria is non-null
FROM (
    SELECT DISTINCT
        state_code, person_id, start_date, end_date
    FROM sub_sessions_with_attributes
) AS spans,
-- Unnest every sub-criteria in the group so there is 1 row for each sub-criteria
-- per sub-session, along with the associated sub-criteria `meets_criteria_default` value
UNNEST
    ([
        STRUCT(
            "CRITERIA_WITH_ARRAY_1" AS criteria_name,
            False AS meets_criteria_default
        ),
        STRUCT(
            "CRITERIA_WITH_ARRAY_2" AS criteria_name,
            False AS meets_criteria_default
        )
    ]) all_criteria
-- Left join all the sub-criteria sub-sessions back in to hydrate the `meets_criteria` column
-- and the reasons fields for cases where the sub-criteria overlaps each sub-session
LEFT JOIN
    sub_sessions_with_attributes AS criteria
USING
    (state_code, person_id, start_date, end_date, criteria_name)
GROUP BY 1, 2, 3, 4
)
,
_pre_sessionized AS
(
SELECT
    state_code,
    person_id,
    start_date,
    end_date,
    meets_criteria,
    reason,
    TO_JSON(STRUCT(
        array_field_one,
        array_field_two
    )) AS reason_v2,
FROM
    criteria_query_base
)
,
_aggregated AS
(

SELECT
    person_id, state_code,
    -- Recalculate session-ids after aggregation
    ROW_NUMBER() OVER (
        PARTITION BY person_id, state_code 
        ORDER BY start_date, IFNULL(end_date, "9999-12-31"),CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2)
    ) AS session_id,
    date_gap_id,
    start_date,
    end_date,
    meets_criteria, reason, reason_v2
FROM (
    SELECT
        person_id, state_code,
        session_id,
        date_gap_id,
        MIN(start_date) OVER w AS start_date,
        IF(MAX(end_date) OVER w = "9999-12-31", NULL, MAX(end_date) OVER w) AS end_date,
        meets_criteria, reason, reason_v2
    FROM
        (
        SELECT 
            *,
            SUM(IF(session_boundary, 1, 0)) OVER (PARTITION BY person_id, state_code,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2) ORDER BY start_date, IFNULL(end_date, "9999-12-31")) AS session_id,
            SUM(IF(date_gap, 1, 0)) OVER (PARTITION BY person_id, state_code ORDER BY start_date, IFNULL(end_date, "9999-12-31")) AS date_gap_id,
        FROM
            (
            SELECT
                person_id, state_code,
                start_date,
                IFNULL(end_date, "9999-12-31") AS end_date,
                -- Define a session boundary if there is no prior adjacent span with the same attribute columns
                COALESCE(LAG(end_date) OVER (PARTITION BY person_id, state_code,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2) ORDER BY start_date, IFNULL(end_date, "9999-12-31")) != start_date, TRUE) AS session_boundary,
                -- Define a date gap if there is no prior adjacent span, regardless of attribute columns
                COALESCE(LAG(end_date) OVER (PARTITION BY person_id, state_code ORDER BY start_date, IFNULL(end_date, "9999-12-31")) != start_date, TRUE) AS date_gap,
                meets_criteria, reason, reason_v2
            FROM _pre_sessionized
            )
        )
        -- TODO(goccy/go-zetasqlite#123): Workaround emulator unsupported QUALIFY without WHERE/HAVING/GROUP BY clause
        WHERE TRUE
        QUALIFY ROW_NUMBER() OVER w = 1
        WINDOW w AS (PARTITION BY person_id, state_code, session_id,CAST(meets_criteria AS STRING) ,TO_JSON_STRING(reason) ,TO_JSON_STRING(reason_v2))
    )

)
SELECT 
    state_code,
    person_id,
    CAST(start_date AS DATE) AS start_date,
    CAST(end_date AS DATE) AS end_date,
    meets_criteria,
    reason,
    reason_v2
FROM _aggregated
"""
        self.assertEqual(expected_query_template, criteria_query.view_query_template)

    def test_criteria_group_two_state_specific_criteria_error(self) -> None:
        """Checks that OR group between state-specific criteria from two different states throws an error"""
        with self.assertRaisesRegex(
            ValueError,
            "Can not combine state-specific criteria from more than one state code.",
        ):
            _ = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.OR,
                criteria_name="CRITERIA_3_AND_CRITERIA_4",
                sub_criteria_list=[
                    CRITERIA_3_STATE_SPECIFIC,
                    CRITERIA_4_STATE_SPECIFIC,
                ],
                allowed_duplicate_reasons_keys=[],
            )

    def test_criteria_group_invalid_reason_aggregate_override(self) -> None:
        """Checks that an error is raised when an aggregate function override is set for a reason outside the group"""
        with self.assertRaisesRegex(
            ValueError,
            "Cannot override aggregate function for reason 'other_reason' since it is "
            "not in the US_KY_CRITERIA_2_AND_CRITERIA_5 reasons fields list: "
            "fees_owed, offense_types",
        ):
            _ = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
                logic_type=TaskCriteriaGroupLogicType.AND,
                criteria_name="US_KY_CRITERIA_2_AND_CRITERIA_5",
                sub_criteria_list=[
                    CRITERIA_2_STATE_AGNOSTIC,
                    CRITERIA_5_STATE_SPECIFIC,
                ],
                allowed_duplicate_reasons_keys=["fees_owed"],
                reasons_aggregate_function_override={
                    "fees_owed": "MIN",
                    "other_reason": "ANY_VALUE",
                },
            )

    def test_or_group_and_inverted_criteria_state_agnostic_criteria_name(self) -> None:
        """Checks OR group with a nested inverted criteria"""
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_CRITERIA_2_OR_NOT_5",
            sub_criteria_list=[
                CRITERIA_2_STATE_AGNOSTIC,
                StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
                    sub_criteria=CRITERIA_5_STATE_SPECIFIC
                ),
            ],
            allowed_duplicate_reasons_keys=["fees_owed"],
            reasons_aggregate_function_override={"fees_owed": "MIN"},
        )
        # Check that a group with one state-specific and two state-agnostic criteria returns a state_code
        self.assertEqual(criteria_group.state_code, StateCode.US_KY)

        # Check that the state-specific criteria is stored in the right state criteria dataset
        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_us_ky",
                table_id="criteria_2_or_not_5_materialized",
            ),
        )

        # Check that meets_criteria_default is True if and only if any sub-criteria is True
        self.assertEqual(criteria_group.meets_criteria_default, False)

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using OR logic:
 - ANOTHER_STATE_AGNOSTIC_CRITERIA: Another state-agnostic criteria
 - US_KY_NOT_CRITERIA_5: A criteria that is met for every period of time when the US_KY_CRITERIA_5 criteria is not met, and vice versa."""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        expected_reasons_field_names = ["fees_owed", "offense_types"]
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, expected_reasons_field_names)

        self._load_data_for_criteria_view(
            criteria_view_builder=CRITERIA_2_STATE_AGNOSTIC,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45},
                    "reason_v2": {"fees_owed": 45},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
                sub_criteria=CRITERIA_5_STATE_SPECIFIC
            ),
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 25, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 25, "offense_types": ["A", "B"]},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                # The MIN value is picked across criteria for the "fees_owed" reason
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 25, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 25, "offense_types": ["A", "B"]},
                },
            ],
        )

    def test_multiple_nested_criteria(self) -> None:
        """Checks nested AND + OR + NOT criteria group"""
        nested_criteria = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_KY_CRITERIA_2_OR_NOT_5",
            sub_criteria_list=[
                CRITERIA_2_STATE_AGNOSTIC,
                StateSpecificInvertedTaskCriteriaBigQueryViewBuilder(
                    sub_criteria=CRITERIA_5_STATE_SPECIFIC
                ),
            ],
            allowed_duplicate_reasons_keys=["fees_owed"],
        )
        other_array_criteria = StateAgnosticTaskCriteriaBigQueryViewBuilder(
            criteria_name="CRITERIA_WITH_ARRAY_2",
            description="Another state-agnostic criteria with array reasons",
            criteria_spans_query_template="SELECT * FROM `{project_id}.sessions.super_sessions_materialized`",
            meets_criteria_default=False,
            reasons_fields=[
                ReasonsField(
                    name="offense_types",
                    type=bigquery.enums.StandardSqlTypeNames.ARRAY,
                    description="Some array",
                ),
            ],
        )
        criteria_group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.AND,
            criteria_name="US_KY_CRITERIA_2_OR_NOT_5_AND_CRITERIA_WITH_ARRAY_2",
            sub_criteria_list=[
                nested_criteria,
                other_array_criteria,
            ],
            allowed_duplicate_reasons_keys=["offense_types"],
            reasons_aggregate_function_override={
                "offense_types": "ARRAY_CONCAT_AGG",
            },
            reasons_aggregate_function_use_ordering_clause={"offense_types"},
        )
        # Check that a group with one state-specific and two state-agnostic criteria returns a state_code
        self.assertEqual(criteria_group.state_code, StateCode.US_KY)

        self.assertEqual(
            criteria_group.table_for_query,
            BigQueryAddress(
                dataset_id="task_eligibility_criteria_us_ky",
                table_id="criteria_2_or_not_5_and_criteria_with_array_2_materialized",
            ),
        )

        # Check that description field is aligned
        expected_description = """
Combines the following criteria queries using AND logic:
 - US_KY_CRITERIA_2_OR_NOT_5: 
    Combines the following criteria queries using OR logic:
     - ANOTHER_STATE_AGNOSTIC_CRITERIA: Another state-agnostic criteria
     - US_KY_NOT_CRITERIA_5: A criteria that is met for every period of time when the US_KY_CRITERIA_5 criteria is not met, and vice versa.
 - CRITERIA_WITH_ARRAY_2: Another state-agnostic criteria with array reasons"""
        self.assertEqual(criteria_group.description, expected_description)

        # Check that reasons fields are properly handled and combined
        expected_reasons_field_names = ["fees_owed", "offense_types"]
        actual_reasons_field_names = [
            field.name for field in criteria_group.reasons_fields
        ]
        self.assertEqual(actual_reasons_field_names, expected_reasons_field_names)

        self._load_data_for_criteria_view(
            criteria_view_builder=nested_criteria,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45, "offense_types": ["C", "D"]},
                    "reason_v2": {"fees_owed": 45, "offense_types": ["C", "D"]},
                },
            ],
        )

        self._load_data_for_criteria_view(
            criteria_view_builder=other_array_criteria,
            criteria_data=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": True,
                    "reason": {"fees_owed": 25, "offense_types": ["A", "B"]},
                    "reason_v2": {"fees_owed": 25, "offense_types": ["A", "B"]},
                },
            ],
        )
        self.run_query_test(
            query_str=criteria_group.build().view_query,
            expected_result=[
                {
                    "state_code": "US_KY",
                    "person_id": 12345,
                    "start_date": date(2024, 1, 1),
                    "end_date": date(2024, 1, 20),
                    "meets_criteria": False,
                    "reason": {"fees_owed": 45, "offense_types": ["A", "B", "C", "D"]},
                    "reason_v2": {
                        "fees_owed": 45,
                        "offense_types": ["A", "B", "C", "D"],
                    },
                },
            ],
        )


class TestCriteriaGroupContactTypes(unittest.TestCase):
    """Tests that a criteria group unions its sub-criteria's contact types."""

    @staticmethod
    def _leaf(
        name: str, contact_types: list[ContactType]
    ) -> StateSpecificTaskCriteriaBigQueryViewBuilder:
        return StateSpecificTaskCriteriaBigQueryViewBuilder(
            state_code=StateCode.US_XX,
            criteria_name=name,
            criteria_spans_query_template="SELECT * FROM `{project_id}.raw.foo`;",
            description="d",
            reasons_fields=[],
            contact_types=contact_types,
        )

    def test_group_unions_sub_criteria_contact_types(self) -> None:
        group = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_XX_GROUP",
            sub_criteria_list=[
                self._leaf("US_XX_A", [ContactType.HOME_VISIT]),
                self._leaf(
                    "US_XX_B",
                    [
                        ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT,
                        ContactType.HOME_VISIT,
                    ],
                ),
            ],
        )
        # Deduplicated and sorted by value ("HOME VISIT" < "SCHEDULED VIRTUAL OFFICE").
        self.assertEqual(
            [ContactType.HOME_VISIT, ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT],
            group.contact_types,
        )

    def test_nested_group_unions_contact_types(self) -> None:
        inner = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.OR,
            criteria_name="US_XX_INNER",
            sub_criteria_list=[
                self._leaf("US_XX_A", [ContactType.HOME_VISIT]),
                self._leaf("US_XX_B", [ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT]),
            ],
        )
        outer = StateSpecificTaskCriteriaGroupBigQueryViewBuilder(
            logic_type=TaskCriteriaGroupLogicType.AND,
            criteria_name="US_XX_OUTER",
            sub_criteria_list=[
                inner,
                self._leaf("US_XX_C", [ContactType.SCHEDULED_FIELD_CONTACT]),
            ],
        )
        # Sorted by value: "HOME VISIT" < "SCHEDULED FIELD" < "SCHEDULED VIRTUAL OFFICE".
        self.assertEqual(
            [
                ContactType.HOME_VISIT,
                ContactType.SCHEDULED_FIELD_CONTACT,
                ContactType.SCHEDULED_VIRTUAL_OFFICE_VISIT,
            ],
            outer.contact_types,
        )
