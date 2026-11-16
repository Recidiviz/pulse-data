# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2022 Recidiviz, Inc.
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
"""Tests for WithMetadataBigQueryView"""
import unittest

from mock import patch

from recidiviz.big_query.address_overrides import BigQueryAddressOverrides
from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.big_query.big_query_view import SimpleBigQueryViewBuilder
from recidiviz.big_query.big_query_view_column import Integer, String
from recidiviz.big_query.big_query_view_sandbox_context import (
    BigQueryViewSandboxContext,
)
from recidiviz.big_query.with_metadata_query_big_query_view import (
    WithMetadataQueryBigQueryViewBuilder,
)


class WithMetadataBigQueryViewTest(unittest.TestCase):
    """Tests for WithMetadataBigQueryView"""

    PROJECT_ID = "recidiviz-project-id"

    def setUp(self) -> None:
        self.metadata_patcher = patch("recidiviz.utils.metadata.project_id")
        self.mock_project_id_fn = self.metadata_patcher.start()
        self.mock_project_id_fn.return_value = self.PROJECT_ID

        self.view_delegate = SimpleBigQueryViewBuilder(
            dataset_id="test_dataset",
            view_id="test_view",
            description="test_view description",
            view_query_template="SELECT NULL LIMIT 0",
            schema=[
                String(
                    name="state_code",
                    description="The state code.",
                    mode="REQUIRED",
                ),
                Integer(
                    name="person_id",
                    description="The person ID.",
                    mode="NULLABLE",
                ),
            ],
        )

    def tearDown(self) -> None:
        self.metadata_patcher.stop()

    def test_metadata_query_basic(self) -> None:
        view = WithMetadataQueryBigQueryViewBuilder(
            delegate=self.view_delegate,
            metadata_query="SELECT {value} as col, {state_code} as state_code",
            value="val",
            state_code="US_XX",
        ).build()

        self.assertEqual(view.metadata_query, "SELECT val as col, US_XX as state_code")
        assert view.schema is not None
        self.assertEqual(
            [(c.name, c.field_type, c.mode) for c in view.schema],
            [
                ("state_code", "STRING", "REQUIRED"),
                ("person_id", "INTEGER", "NULLABLE"),
            ],
        )

    def test_all_referenced_tables_includes_metadata_query(self) -> None:
        # all_referenced_tables must union the delegate query's parents with the
        # metadata query's parents; the metadata query's tables never appear in the
        # delegate's view_query_template.
        delegate = SimpleBigQueryViewBuilder(
            dataset_id="test_dataset",
            view_id="test_view",
            description="test_view description",
            view_query_template="SELECT * FROM `{project_id}.source_dataset.source_table`",
            schema=[String(name="state_code", description="d", mode="REQUIRED")],
        )
        view = WithMetadataQueryBigQueryViewBuilder(
            delegate=delegate,
            metadata_query="SELECT update_datetime FROM `{project_id}.metadata_dataset.metadata_table`",
        ).build()

        self.assertEqual(
            view.all_referenced_tables,
            {
                BigQueryAddress(dataset_id="source_dataset", table_id="source_table"),
                BigQueryAddress(
                    dataset_id="metadata_dataset", table_id="metadata_table"
                ),
            },
        )

    def test_metadata_query_with_overrides(self) -> None:
        address_overrides = (
            BigQueryAddressOverrides.Builder(sandbox_prefix="my_override")
            .register_sandbox_override_for_entire_dataset("dataset")
            .build()
        )
        sandbox_context = BigQueryViewSandboxContext(
            parent_address_overrides=address_overrides,
            parent_address_formatter_provider=None,
            output_sandbox_dataset_prefix="my_override",
            state_code_filter=None,
        )

        view = WithMetadataQueryBigQueryViewBuilder(
            delegate=self.view_delegate,
            metadata_query="SELECT value from `{project_id}.{view_dataset}.table`, {state_code} as state_code",
            state_code="US_XX",
            view_dataset="dataset",
        ).build(sandbox_context=sandbox_context)

        self.assertEqual(
            view.metadata_query,
            "SELECT value from `recidiviz-project-id.my_override_dataset.table`, US_XX as state_code",
        )
