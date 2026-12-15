# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2021 Recidiviz, Inc.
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
"""
Generates a JSON file that can be used to seed the emulator with source tables
"""
import datetime
import json
import logging
import os
from typing import Any, Callable, Literal, Sequence

import attr
import pandas as pd
from google.cloud import bigquery
from google.cloud.bigquery import SchemaField
from more_itertools import one

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.common import attr_validators
from recidiviz.source_tables.source_table_config import SourceTableCollection
from recidiviz.tests.test_setup_utils import BQ_EMULATOR_PROJECT_ID

SOURCE_TABLES_FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "./fixtures")
SOURCE_TABLES_FIXTURE_FILE_NAME = "emulator_source_tables.json"
SOURCE_TABLES_JSON_PATH = os.path.join(
    SOURCE_TABLES_FIXTURES_DIR, SOURCE_TABLES_FIXTURE_FILE_NAME
)

NESTED_TYPES = {"STRUCT", "RECORD"}


# The JSON classes below are attrs-based dataclasses intended for serialization to the file-format used  by
# the emulator to load initial data.
@attr.s(auto_attribs=True)
class ColumnJSON:
    """Represents a single column in a BQ table."""

    name: str
    type: str
    mode: Literal["NULLABLE", "REPEATED", "REQUIRED"]
    # Fields are nested columns for STRUCT values
    fields: list["ColumnJSON"] | None = attr.ib(default=None)

    @fields.validator
    def validate_is_struct_type(self, _attribute: str, value: list | None) -> None:
        if self.type not in NESTED_TYPES and value:
            raise ValueError("Cannot set struct fields on non-struct type column")


@attr.s(auto_attribs=True)
class TableJSON:
    """Represents a single BQ table."""

    id: str
    columns: list[ColumnJSON]
    # Rows the emulator populates the table with as it boots. Left None for a
    # table that should be created empty.
    data: list[dict[str, Any]] | None = attr.ib(default=None)


@attr.s(auto_attribs=True)
class DatasetJSON:
    """Represents a single BQ dataset."""

    id: str
    tables: list[TableJSON]


@attr.s(auto_attribs=True)
class ProjectJSON:
    """Represents a single BQ project.
    Can be transformed to a dictionary suitable for conversion to JSON via attrs.as_dict()
    """

    id: str
    datasets: list[DatasetJSON]

    def add_dataset(self, dataset_id: str) -> DatasetJSON:
        """Returns a dataset object for the dataset with the given id, creating a new one if it does not exit."""
        try:
            dataset = one(
                dataset for dataset in self.datasets if dataset.id == dataset_id
            )
        except ValueError:
            dataset = DatasetJSON(id=dataset_id, tables=[])
            self.datasets.append(dataset)

        return dataset

    def add_table(self, dataset_id: str, table_yaml: TableJSON) -> None:
        self.add_dataset(dataset_id).tables.append(table_yaml)


@attr.define(frozen=True, kw_only=True)
class SeededTable:
    """A table the emulator creates and fills with data as it boots, rather than one
    a test creates and loads over HTTP.

    Use for a large fixture that every test in a class reads and none of them
    writes: seeding moves the cost from once per test to once per emulator.
    """

    address: BigQueryAddress = attr.ib(
        validator=attr.validators.instance_of(BigQueryAddress)
    )
    """Address the table is created at."""

    schema: list[SchemaField] = attr.ib(
        validator=[
            attr_validators.is_non_empty_list_of(SchemaField),
        ]
    )
    """Schema the table is created with."""

    rows: list[dict[str, Any]] = attr.ib(validator=attr_validators.is_list)
    """Rows the table is populated with, keyed by column name. Values must already
    be JSON-serializable and typed to match |schema| - the emulator reads them as
    written, with no client-side conversion in between."""


def _seeded_boolean_value(cell_value: str) -> bool:
    """Returns the boolean a BOOLEAN fixture cell encodes, rejecting anything
    that is not true or false (in any casing) rather than coercing it."""
    normalized = cell_value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    raise ValueError(f"BOOLEAN fixture cell [{cell_value}] must be true or false.")


def _seeded_date_value(cell_value: str) -> str:
    """Returns a DATE fixture cell unchanged after checking it is an ISO date,
    so a malformed date fails here rather than inside the emulator."""
    try:
        datetime.date.fromisoformat(cell_value)
    except ValueError as e:
        raise ValueError(
            f"DATE fixture cell [{cell_value}] is not an ISO date (YYYY-MM-DD)."
        ) from e
    return cell_value


# Fixture CSVs are read as strings, but the emulator reads the values in its source
# table file as written, with no client-side conversion in between. Each BigQuery type
# a seeded fixture table can use therefore needs a function turning the fixture's
# string into the JSON value that type implies. These builders cover scalar
# (non-REPEATED) columns; _seeded_json_value_builder picks the builder for a column,
# including the REPEATED case. DATETIME is passed through unvalidated because raw
# data fixtures legitimately write it in several forms the emulator accepts.
_SEEDED_SCALAR_JSON_VALUE_BUILDERS: dict[str, Callable[[str], Any]] = {
    bigquery.enums.SqlTypeNames.STRING.value: str,
    bigquery.enums.SqlTypeNames.DATE.value: _seeded_date_value,
    bigquery.enums.SqlTypeNames.DATETIME.value: str,
    bigquery.enums.SqlTypeNames.INTEGER.value: int,
    bigquery.enums.SqlTypeNames.BOOLEAN.value: _seeded_boolean_value,
}


def csv_cell_for_repeated_string_values(values: Sequence[str]) -> str:
    """Returns the fixture-CSV encoding of a REPEATED STRING cell: the JSON
    array form _repeated_string_values parses back, e.g. ["ANN", "MARIE"] or
    [] for an empty array."""
    return json.dumps(list(values))


def _repeated_string_values(cell_value: str) -> list[str]:
    """Returns the string values a REPEATED STRING fixture cell encodes. Cells
    use the JSON array form csv_cell_for_repeated_string_values writes."""
    try:
        values = json.loads(cell_value)
    except json.JSONDecodeError as e:
        raise ValueError(
            f"REPEATED STRING fixture cell [{cell_value}] is not valid JSON. "
            f'Write array cells as JSON arrays of strings, e.g. ["ANN", "MARIE"] '
            f"or [] for an empty array."
        ) from e
    if not isinstance(values, list) or not all(
        isinstance(value, str) for value in values
    ):
        raise ValueError(
            f"REPEATED STRING fixture cell [{cell_value}] is not a JSON array "
            f"of strings."
        )
    return values


def _seeded_json_value_builder(column: SchemaField) -> Callable[[str], Any] | None:
    """Returns the function turning a fixture cell string into the JSON value
    |column| implies, or None when the column's type/mode combination has no
    conversion defined."""
    if column.mode == "REPEATED":
        if column.field_type == bigquery.enums.SqlTypeNames.STRING.value:
            return _repeated_string_values
        return None
    return _SEEDED_SCALAR_JSON_VALUE_BUILDERS.get(column.field_type)


def _seeded_json_value(
    builder: Callable[[str], Any], column_name: str, cell_value: str
) -> Any:
    """Returns |builder| applied to |cell_value|, naming the column in the error
    when the cell does not parse as its column's type."""
    try:
        return builder(cell_value)
    except ValueError as e:
        raise ValueError(
            f"Fixture cell [{cell_value}] in column [{column_name}] does not "
            f"parse as the column's BigQuery type."
        ) from e


def build_seeded_rows(
    *, schema: list[SchemaField], df: pd.DataFrame
) -> list[dict[str, Any]]:
    """Returns |df|'s rows with each value converted to the JSON type its column's
    BigQuery type implies, as SeededTable rows require. Raised errors name the
    failing column, not the table; callers seeding a specific table should catch
    and re-raise with the table's name.
    """
    value_builders = {}
    unsupported_columns = set()
    for column in schema:
        if (builder := _seeded_json_value_builder(column)) is None:
            unsupported_columns.add(column.name)
        else:
            value_builders[column.name] = builder
    if unsupported_columns:
        raise ValueError(
            f"Cannot seed fixture: columns {sorted(unsupported_columns)} have "
            f"type/mode combinations that have no JSON conversion defined."
        )
    if unknown_columns := set(df.columns) - set(value_builders):
        raise ValueError(
            f"Fixture has columns {sorted(unknown_columns)} that are not in its "
            f"BigQuery schema."
        )
    return [
        {
            name: (
                None
                if value is None
                else _seeded_json_value(value_builders[name], name, value)
            )
            for name, value in row.items()
        }
        for row in df.to_dict("records")
    ]


def build_column_from_schema_field(schema_field: SchemaField) -> ColumnJSON:
    return ColumnJSON(
        name=schema_field.name,
        type=schema_field.field_type,
        mode=schema_field.mode,
        fields=[build_column_from_schema_field(field) for field in schema_field.fields],
    )


def _update_with_all_source_table_schemas(
    project_json: ProjectJSON,
    source_table_collections: list[SourceTableCollection],
) -> None:
    """Given a set of source table collections, add their corresponding datasets and tables to a ProjectJSON instance"""
    logging.getLogger().setLevel(logging.INFO)
    logging.info("Getting source table schemas configs...")

    for source_table_collection in source_table_collections:
        project_json.add_dataset(source_table_collection.dataset_id)

    source_tables_by_address = {
        address: source_table_config
        for source_table_collection in source_table_collections
        for address, source_table_config in source_table_collection.source_tables_by_address.items()
    }

    for address, table in source_tables_by_address.items():
        columns = [
            build_column_from_schema_field(column) for column in table.all_schema_fields
        ]

        project_json.add_table(
            address.dataset_id, TableJSON(id=address.table_id, columns=columns)
        )


def _update_with_seeded_tables(
    project_json: ProjectJSON, seeded_tables: Sequence[SeededTable]
) -> None:
    """Adds each seeded table, schema and rows together, to a ProjectJSON instance."""
    for seeded_table in seeded_tables:
        project_json.add_table(
            seeded_table.address.dataset_id,
            TableJSON(
                id=seeded_table.address.table_id,
                columns=[
                    build_column_from_schema_field(column)
                    for column in seeded_table.schema
                ],
                data=seeded_table.rows,
            ),
        )


def _project_json_as_dict(project_json: ProjectJSON) -> dict[str, Any]:
    """Returns the JSON-ready dict form of |project_json|.

    Seeded row data is spliced in after the attrs conversion rather than passed
    through it. attrs recurses into every row and rebuilds it, which for a
    multi-megabyte fixture costs several times more than serializing the rows does.
    Excluding the field also keeps tables that seed no data byte-identical to what
    this module produced before seeding existed.
    """
    rows_by_address = {
        (dataset.id, table.id): table.data
        for dataset in project_json.datasets
        for table in dataset.tables
        if table.data is not None
    }
    project_dict: dict[str, Any] = attr.asdict(
        project_json, filter=attr.filters.exclude(attr.fields(TableJSON).data)
    )
    for dataset_dict in project_dict["datasets"]:
        for table_dict in dataset_dict["tables"]:
            address = (dataset_dict["id"], table_dict["id"])
            if address in rows_by_address:
                table_dict["data"] = rows_by_address[address]
    return project_dict


def write_emulator_source_tables_json(
    *,
    source_table_collections: list[SourceTableCollection],
    file_name: str,
    seeded_tables: Sequence[SeededTable] = (),
) -> str:
    """Given a set of source table collections, generate an emulator-compatible json input schema and write it to
    disk. Any |seeded_tables| are written alongside them, with their rows, so the
    emulator comes up with those tables already populated."""
    project_json = ProjectJSON(id=BQ_EMULATOR_PROJECT_ID, datasets=[])
    _update_with_all_source_table_schemas(
        project_json, source_table_collections=source_table_collections
    )
    _update_with_seeded_tables(project_json, seeded_tables)

    source_table_file = os.path.join(SOURCE_TABLES_FIXTURES_DIR, file_name)
    if not os.path.exists(SOURCE_TABLES_FIXTURES_DIR):
        os.mkdir(SOURCE_TABLES_FIXTURES_DIR)

    with open(source_table_file, "w", encoding="utf-8") as f:
        f.write(json.dumps({"projects": [_project_json_as_dict(project_json)]}))

    logging.info("Wrote source table output to %s!", source_table_file)

    return str(source_table_file)
