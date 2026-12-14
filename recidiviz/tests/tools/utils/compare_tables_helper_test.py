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
"""Tests for compare_tables_helper.py."""
from typing import Any

import pytest
from google.cloud import bigquery

from recidiviz.big_query.big_query_address import (
    BigQueryAddress,
    ProjectSpecificBigQueryAddress,
)
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tools.utils.compare_tables_helper import (
    ComparedColumn,
    compare_table_or_view,
    compare_tables_on_columns,
)

_DATASET_ID = "comparison_inputs"
_OUTPUT_DATASET_ID = "comparison_outputs"
_ORIGINAL_ADDRESS = BigQueryAddress(dataset_id=_DATASET_ID, table_id="original")
_NEW_ADDRESS = BigQueryAddress(dataset_id=_DATASET_ID, table_id="new")

_PERSON_ID_FIELD = bigquery.SchemaField("person_id", "INT64")
_DISTRICT_FIELD = bigquery.SchemaField("district", "STRING")
_FLAG_FIELD = bigquery.SchemaField("flag", "BOOL")
_SCHEMA = [_PERSON_ID_FIELD, _DISTRICT_FIELD, _FLAG_FIELD]


@pytest.mark.uses_bq_emulator
class CompareTablesOnColumnsTest(BigQueryEmulatorTestCase):
    """Tests for compare_tables_on_columns and compare_table_or_view."""

    def setUp(self) -> None:
        super().setUp()
        self.create_mock_table(_ORIGINAL_ADDRESS, _SCHEMA)
        self.create_mock_table(_NEW_ADDRESS, _SCHEMA, create_dataset=False)

    def _load(
        self, *, original_rows: list[dict[str, Any]], new_rows: list[dict[str, Any]]
    ) -> None:
        self.load_rows_into_table(_ORIGINAL_ADDRESS, original_rows)
        self.load_rows_into_table(_NEW_ADDRESS, new_rows)

    def _compare(self, compared_columns: list[ComparedColumn]) -> Any:
        return compare_tables_on_columns(
            bq_client=self.bq_client,
            address_original=_ORIGINAL_ADDRESS.to_project_specific_address(
                self.project_id
            ),
            address_new=_NEW_ADDRESS.to_project_specific_address(self.project_id),
            compared_columns=compared_columns,
            primary_key_columns=["person_id"],
            output_dataset_id=_OUTPUT_DATASET_ID,
            output_table_prefix="t",
            ignore_case=False,
        )

    def _differences_address(self) -> BigQueryAddress:
        return BigQueryAddress(dataset_id=_OUTPUT_DATASET_ID, table_id="t_differences")

    def _assert_flattened_differences(
        self, table_id: str, expected_rows: list[dict[str, Any]]
    ) -> None:
        """Asserts the rows of a differences table with every column, after
        splitting each o/n struct into two columns, since the emulator harness
        cannot compare struct values."""
        self.run_query_test(
            f"""
            SELECT
              person_id,
              district.o AS district_o, district.n AS district_n,
              flag.o AS flag_o, flag.n AS flag_n,
              in_original, in_new
            FROM `{self.project_id}.{_OUTPUT_DATASET_ID}.{table_id}`
            """,
            expected_rows,
        )

    def test_compare_tables_on_columns_identical_rows(self) -> None:
        self._load(
            original_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 2, "district": "D2", "flag": False},
            ],
            new_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 2, "district": "D2", "flag": False},
            ],
        )

        result = self._compare(
            [
                ComparedColumn.plain(_PERSON_ID_FIELD),
                ComparedColumn.plain(_DISTRICT_FIELD),
                ComparedColumn.plain(_FLAG_FIELD),
            ]
        )

        self.assertEqual(2, result.count_original)
        self.assertEqual(2, result.count_new)
        self.assertEqual(2, result.count_in_both)
        self.compare_table_to_results(self._differences_address(), [])

    def test_compare_tables_on_columns_reports_changed_column(self) -> None:
        self._load(
            original_rows=[{"person_id": 1, "district": "D1", "flag": True}],
            new_rows=[{"person_id": 1, "district": "D2", "flag": True}],
        )

        result = self._compare(
            [
                ComparedColumn.plain(_PERSON_ID_FIELD),
                ComparedColumn.plain(_DISTRICT_FIELD),
                ComparedColumn.plain(_FLAG_FIELD),
            ]
        )

        self.assertEqual(1, result.count_original_not_new)
        self.assertEqual(1, result.count_new_not_original)
        self._assert_flattened_differences(
            "t_differences",
            [
                {
                    "person_id": 1,
                    "district_o": "D1",
                    "district_n": "D2",
                    "flag_o": None,
                    "flag_n": None,
                    "in_original": True,
                    "in_new": True,
                }
            ],
        )

    def test_compare_tables_on_columns_ignores_columns_not_listed(self) -> None:
        self._load(
            original_rows=[{"person_id": 1, "district": "D1", "flag": True}],
            new_rows=[{"person_id": 1, "district": "D2", "flag": True}],
        )

        self._compare(
            [ComparedColumn.plain(_PERSON_ID_FIELD), ComparedColumn.plain(_FLAG_FIELD)]
        )

        self.compare_table_to_results(self._differences_address(), [])

    def test_compare_tables_on_columns_uses_select_expression(self) -> None:
        self._load(
            original_rows=[{"person_id": 1, "district": "D1", "flag": True}],
            new_rows=[{"person_id": 1, "district": "D1", "flag": False}],
        )

        self._compare(
            [
                ComparedColumn.plain(_PERSON_ID_FIELD),
                ComparedColumn.plain(_DISTRICT_FIELD),
                # Nulls the flag on both sides, since no row has district D9.
                ComparedColumn(
                    schema_field=_FLAG_FIELD,
                    select_expression="IF(district = 'D9', flag, NULL)",
                ),
            ]
        )

        self.compare_table_to_results(self._differences_address(), [])

    def test_compare_tables_on_columns_reports_extra_duplicate_row(self) -> None:
        self._load(
            original_rows=[{"person_id": 1, "district": "D1", "flag": True}],
            new_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 1, "district": "D1", "flag": True},
            ],
        )

        result = self._compare(
            [
                ComparedColumn.plain(_PERSON_ID_FIELD),
                ComparedColumn.plain(_DISTRICT_FIELD),
                ComparedColumn.plain(_FLAG_FIELD),
            ]
        )

        self.assertEqual(1, result.count_original)
        self.assertEqual(2, result.count_new)
        self.assertEqual(1, result.count_in_both)
        self.assertEqual(0, result.count_original_not_new)
        self.assertEqual(1, result.count_new_not_original)
        self._assert_flattened_differences(
            "t_differences",
            [
                {
                    "person_id": 1,
                    "district_o": None,
                    "district_n": "D1",
                    "flag_o": None,
                    "flag_n": True,
                    "in_original": False,
                    "in_new": True,
                }
            ],
        )

    def test_compare_tables_on_columns_reports_row_duplicated_only_on_compared_columns(
        self,
    ) -> None:
        self._load(
            original_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 1, "district": "D2", "flag": True},
            ],
            new_rows=[{"person_id": 1, "district": "D1", "flag": True}],
        )

        # Both original rows read (1, True) on the compared columns.
        result = self._compare(
            [ComparedColumn.plain(_PERSON_ID_FIELD), ComparedColumn.plain(_FLAG_FIELD)]
        )

        self.assertEqual(2, result.count_original)
        self.assertEqual(1, result.count_new)
        self.assertEqual(1, result.count_in_both)
        self.assertEqual(1, result.count_original_not_new)
        self.assertEqual(0, result.count_new_not_original)

    def test_compare_tables_on_columns_matches_duplicates_one_to_one(self) -> None:
        self._load(
            original_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 1, "district": "D1", "flag": True},
            ],
            new_rows=[
                {"person_id": 1, "district": "D1", "flag": True},
                {"person_id": 1, "district": "D1", "flag": True},
            ],
        )

        result = self._compare(
            [
                ComparedColumn.plain(_PERSON_ID_FIELD),
                ComparedColumn.plain(_DISTRICT_FIELD),
                ComparedColumn.plain(_FLAG_FIELD),
            ]
        )

        self.assertEqual(2, result.count_original)
        self.assertEqual(2, result.count_new)
        self.assertEqual(2, result.count_in_both)
        self.compare_table_to_results(self._differences_address(), [])

    def test_compare_table_or_view_unchanged(self) -> None:
        self._load(
            original_rows=[{"person_id": 1, "district": "D1", "flag": True}],
            new_rows=[{"person_id": 1, "district": "D2", "flag": True}],
        )

        result = compare_table_or_view(
            address_original=_ORIGINAL_ADDRESS.to_project_specific_address(
                self.project_id
            ),
            address_new=_NEW_ADDRESS.to_project_specific_address(self.project_id),
            comparison_output_dataset_id=_OUTPUT_DATASET_ID,
            primary_keys=["person_id"],
            grouping_columns=None,
        )

        self.assertEqual(
            ProjectSpecificBigQueryAddress(
                project_id=self.project_id,
                dataset_id=_OUTPUT_DATASET_ID,
                table_id="original_differences",
            ),
            result.differences_output_address,
        )
        self._assert_flattened_differences(
            "original_differences",
            [
                {
                    "person_id": 1,
                    "district_o": "D1",
                    "district_n": "D2",
                    "flag_o": None,
                    "flag_n": None,
                    "in_original": True,
                    "in_new": True,
                }
            ],
        )
