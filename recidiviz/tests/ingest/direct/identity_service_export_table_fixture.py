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
"""Encapsulates operations on identity service export table fixtures for
ingest view testing, the way RawDataFixture does for raw data fixtures."""
import functools
import os

import pandas as pd
from google.cloud.bigquery import SchemaField
from google.cloud.bigquery.enums import SqlTypeNames

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.common.constants.tenants import Tenant
from recidiviz.source_tables.identity_service_export_source_tables import (
    build_identity_service_export_source_table_collection_for_tenant,
)
from recidiviz.tests.big_query.big_query_emulator_input_schema_json import (
    SeededTable,
    build_seeded_rows,
    csv_cell_for_repeated_string_values,
)
from recidiviz.tests.ingest.direct.fixture_util import (
    fixture_path_for_identity_service_export_table,
    load_dataframe_from_path,
)


@functools.cache
def _export_schemas_by_table_id(tenant: Tenant) -> dict[str, list[SchemaField]]:
    """Returns the BQ schema of every table in the tenant's identity service
    export dataset, keyed by table id."""
    collection = build_identity_service_export_source_table_collection_for_tenant(
        tenant
    )
    return {
        address.table_id: config.schema_fields
        for address, config in collection.source_tables_by_address.items()
    }


class IdentityServiceExportTableFixture:
    """Encapsulates data and related operations on identity service export
    table fixtures for ingest view testing.

    When an ingest view reads an export table, tests for that view read the
    table's rows from a fixture CSV. Unlike raw
    data fixtures, export fixtures carry no file_id / update_datetime /
    is_deleted metadata columns: the export has no update history. They also
    carry no tenant column: each tenant's export lives in its own dataset.
    """

    def __init__(self, tenant: Tenant, export_table_id: str) -> None:
        schemas_by_table_id = _export_schemas_by_table_id(tenant)
        if export_table_id not in schemas_by_table_id:
            raise ValueError(
                f"Found no identity service export table with id "
                f"[{export_table_id}]. Valid tables: "
                f"[{', '.join(sorted(schemas_by_table_id))}]."
            )
        self.tenant = tenant
        self.export_table_id = export_table_id
        self.schema = schemas_by_table_id[export_table_id]

    def _check_dataframe_schema(self, df: pd.DataFrame, fixture_path: str) -> None:
        schema_columns = {column.name for column in self.schema}
        if extra_columns := set(df.columns) - schema_columns:
            raise ValueError(
                f"Found extra columns [{sorted(extra_columns)}] for fixture "
                f"[{fixture_path}] that are not columns of export table "
                f"[{self.export_table_id}]."
            )
        if missing_columns := schema_columns - set(df.columns):
            raise ValueError(
                f"Fixture [{fixture_path}] is missing columns "
                f"[{sorted(missing_columns)}] of export table "
                f"[{self.export_table_id}]."
            )

    def read_fixture_file_into_dataframe(self, test_identifier: str) -> pd.DataFrame:
        """Returns the fixture rows for |test_identifier| as a dataframe,
        validated against the export table's schema."""
        fixture_path = fixture_path_for_identity_service_export_table(
            self.tenant, self.export_table_id, test_identifier
        )
        try:
            df = load_dataframe_from_path(fixture_path, fixture_columns=None)
        except Exception as e:
            raise ValueError(
                f"Failed to load fixture for export table "
                f"[{self.export_table_id}] for test [{test_identifier}]"
            ) from e
        self._check_dataframe_schema(df, fixture_path)
        return df

    def to_seeded_table(self, *, test_identifier: str, dataset_id: str) -> SeededTable:
        """Returns this fixture's data for |test_identifier| as a table the
        emulator creates and fills as it boots, at |dataset_id|.

        Tests that share an emulator each get their own dataset, so
        |dataset_id| is what keeps one test's export data from being visible to
        another's query.
        """
        df = self.read_fixture_file_into_dataframe(test_identifier)
        try:
            rows = build_seeded_rows(schema=self.schema, df=df)
        except ValueError as e:
            raise ValueError(
                f"Cannot seed fixture for export table [{self.export_table_id}] "
                f"for test [{test_identifier}]."
            ) from e
        return SeededTable(
            address=BigQueryAddress(
                dataset_id=dataset_id, table_id=self.export_table_id
            ),
            schema=self.schema,
            rows=rows,
        )

    def to_empty_seeded_table(self, *, dataset_id: str) -> SeededTable:
        """Returns this fixture's table, with its schema but no rows, for the
        emulator to create at |dataset_id| as it boots."""
        return SeededTable(
            address=BigQueryAddress(
                dataset_id=dataset_id, table_id=self.export_table_id
            ),
            schema=self.schema,
            rows=[],
        )

    def write_dataframe_into_fixture_file(
        self, df: pd.DataFrame, test_identifier: str
    ) -> None:
        """Writes |df| as the fixture rows for |test_identifier|. REPEATED
        STRING columns hold arrays of values per cell, which df.to_csv would
        write as their Python repr; they are converted to the JSON-array cell
        form build_seeded_rows reads back."""
        fixture_path = fixture_path_for_identity_service_export_table(
            self.tenant, self.export_table_id, test_identifier
        )
        self._check_dataframe_schema(df, fixture_path)
        df = df.copy()
        for column in self.schema:
            if (
                column.mode == "REPEATED"
                and column.field_type == SqlTypeNames.STRING.value
                and column.name in df.columns
            ):
                df[column.name] = df[column.name].apply(
                    csv_cell_for_repeated_string_values
                )
        os.makedirs(os.path.dirname(fixture_path), exist_ok=True)
        df.to_csv(fixture_path, index=False)
