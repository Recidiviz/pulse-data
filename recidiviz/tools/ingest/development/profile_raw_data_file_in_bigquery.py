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
"""Prints a one-line summary of each column of a raw data file in GCS, to help write
the file's raw data config. BigQuery reads the file where it is, through a temporary
external table, so no copy of the data goes to this machine or stays in BigQuery.

For example, for a file with 519,283 rows the script prints lines like these
(abridged):

    Header (7 columns): SENTPROPERTIESID, OFFSENTENCESID, PROPERTYTYPEID, ...
    Rows: 519283
    Primary key [SENTPROPERTIESID]: 0 duplicate keys, 0 rows with a null key column

    SENTPROPERTIESID: non-null 519283, distinct 519283, most common: 100001 (1), ...;
        shapes (6): 999999 (421571), 99999 (87845), ...
    PROPERTYSET: non-null 220413, distinct 2, values: 1 (136844), 0 (83569)
    MODIFYDATETIME: non-null 519283, distinct 2716, most common: 2015-09-25 (61733), ...;
        shapes (1): 9999-99-99 (519283)

A column with at most 20 distinct values prints all of them, with counts. Another
column prints its 5 most common values and its 5 most common value shapes, where
each digit becomes 9 and each letter becomes a. The script prints each value cut to
50 characters. It reads the first 64 KiB of the file only to find the header row.

The script refuses files from US_ME and US_CA, whose raw data we must not read.

When BigQuery cannot read the file, the script prints the header and the reason, and
exits with code 2. BigQuery cannot read a file with a line terminator other than a
newline, a file in an encoding that BigQuery does not support, a file with a separator
that is more than one byte, or a file with a row that has the wrong number of fields.
When the first 64 KiB of the file hold no line terminator, the script prints nothing
from the file and exits with code 3, because the terminator setting is most likely
wrong. The script reads escape sequences such as '\\n' in --separator and
--custom-line-terminator as the characters they mean.

Example usage:
    python -m recidiviz.tools.ingest.development.profile_raw_data_file_in_bigquery \
        --gcs-path gs://recidiviz-staging-direct-ingest-state-us-xx/unprocessed_..._raw_offenders.csv \
        --separator '|' \
        --encoding UTF-8 \
        --ignore-quotes False \
        [--custom-line-terminator '†'] \
        [--has-header-row False] \
        [--primary-key-columns OFFENDER_ID] \
        [--write-table-definition /path/to/table_definition.json]

With --write-table-definition, the script also writes the external table definition,
which holds only the file's path, schema, and CSV settings, so that other queries can
read the file with:
    bq query --nouse_legacy_sql --external_table_definition=raw::/path/to/table_definition.json \
        'SELECT ... FROM raw'
"""
import argparse
import csv
import json
import re
import sys

import attr
from google.api_core import exceptions as google_api_exceptions
from google.cloud import bigquery, storage

from recidiviz.big_query.big_query_utils import (
    is_big_query_valid_delimiter,
    is_big_query_valid_encoding,
    is_big_query_valid_line_terminator,
    to_big_query_valid_encoding,
)
from recidiviz.cloud_storage.gcsfs_path import GcsfsFilePath
from recidiviz.common import attr_validators
from recidiviz.common.constants.csv import DEFAULT_CSV_LINE_TERMINATOR
from recidiviz.utils.environment import GCP_PROJECT_STAGING
from recidiviz.utils.params import str_to_bool

# Name of the temporary external table in the profile query.
EXTERNAL_TABLE_NAME = "raw"

# Bytes read from the start of the file to find the header row.
HEADER_READ_BYTES = 64 * 1024

# Exit code when BigQuery cannot read the file.
EXIT_CODE_BIGQUERY_CANNOT_READ_FILE = 2

# Exit code when the script cannot find the end of the header row.
EXIT_CODE_HEADER_NOT_FOUND = 3

# Escape sequences that a shell passes to the script as two characters, such as
# '\n' for --custom-line-terminator '†\n', mapped to the characters they mean.
_ESCAPE_SEQUENCES = {"\\n": "\n", "\\r": "\r", "\\t": "\t"}

_BYTE_ORDER_MARK = "\ufeff"

_BIGQUERY_COLUMN_NAME_REGEX = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,299}$")
# States whose raw data we must not read, as their ingest bucket names spell them.
_BLOCKED_STATE_BUCKET_PARTS = ("-us-me", "-us-ca")

_MAX_COMMON_VALUES = 5
_MAX_LISTED_SHAPES = 5
_MAX_LISTED_VALUES = 20
_MAX_SHAPE_LENGTH = 30
_MAX_VALUE_LENGTH = 50

_COL_POSITION = "pos"
_COL_NON_NULL = "non_null"
_COL_DISTINCT = "distinct_values"
_COL_VALUES = "listed_values"
_COL_COMMON_VALUES = "common_values"
_COL_SHAPES = "top_shapes"
_COL_SHAPE_COUNT = "shape_count"
_COL_ROWS = "row_count"
_COL_DUPLICATE_KEYS = "duplicate_keys"
_COL_NULL_KEY_ROWS = "null_key_rows"


class BigQueryCannotReadFileError(Exception):
    """Raised when BigQuery cannot read a raw data file through an external table."""


class RawFileHeaderNotFoundError(Exception):
    """Raised when the start of a raw data file holds no end of the header row, which
    usually means that the line terminator setting does not match the file."""


@attr.define(frozen=True, kw_only=True)
class RawFileColumn:
    """One column of a raw data file, as the profile query reads it."""

    file_column_name: str = attr.ib(validator=attr_validators.is_str)
    """The column's name in the file's header, or its 1-based position when the file
    has no header row."""

    bigquery_column_name: str = attr.ib(validator=attr_validators.is_str)
    """The column's name in the external table. It is the file column name when that
    is a valid BigQuery column name, and c0, c1, and so on otherwise."""


def read_header(
    *,
    text: str,
    separator: str,
    custom_line_terminator: str | None,
    ignore_quotes: bool,
) -> list[str]:
    """Returns the fields of the first row of text, the start of a raw data file. The
    arguments match the separator, custom_line_terminator, and ignore_quotes config
    settings.
    """
    if custom_line_terminator:
        first_line = text.split(custom_line_terminator, 1)[0]
    else:
        first_line = text.splitlines()[0]
    if ignore_quotes:
        return [field.strip() for field in first_line.split(separator)]
    reader = csv.reader([first_line], delimiter=separator)
    return [field.strip() for field in next(reader)]


def decode_escape_sequences(value: str) -> str:
    """Returns value with each escape sequence that a shell passes as two characters,
    such as backslash and n, replaced with the character it means, such as a newline.
    """
    for escape_sequence, character in _ESCAPE_SEQUENCES.items():
        value = value.replace(escape_sequence, character)
    return value


def find_header(
    *,
    start_bytes: bytes,
    is_whole_file: bool,
    encoding: str,
    separator: str,
    custom_line_terminator: str | None,
    ignore_quotes: bool,
) -> list[str]:
    """Returns the fields of the first row of a raw data file, from start_bytes, the
    first bytes of the file. Raises RawFileHeaderNotFoundError, without returning any
    data, when start_bytes holds no line terminator and is not a whole file of one
    line. In that case the terminator setting is most likely wrong, and the first row
    would hold many rows of data.
    """
    text = start_bytes.decode(encoding, errors="replace").removeprefix(_BYTE_ORDER_MARK)
    line_terminator = custom_line_terminator or DEFAULT_CSV_LINE_TERMINATOR
    is_one_line_file = is_whole_file and not any(c in text for c in "\r\n")
    if line_terminator not in text and not is_one_line_file:
        raise RawFileHeaderNotFoundError(
            f"Found no line terminator [{line_terminator!r}] in the first "
            f"{len(start_bytes)} bytes of the file. Check the "
            f"--custom-line-terminator argument against the state's raw data config."
        )
    return read_header(
        text=text,
        separator=separator,
        custom_line_terminator=custom_line_terminator,
        ignore_quotes=ignore_quotes,
    )


def check_big_query_can_read_file(
    *, separator: str, encoding: str, custom_line_terminator: str | None
) -> None:
    """Raises BigQueryCannotReadFileError when BigQuery cannot read a file with these
    raw data config settings without the pre-import normalization that raw data
    import does first.
    """
    if custom_line_terminator and not is_big_query_valid_line_terminator(
        custom_line_terminator
    ):
        raise BigQueryCannotReadFileError(
            f"BigQuery cannot read a file with the custom line terminator "
            f"[{custom_line_terminator!r}]."
        )
    if not is_big_query_valid_encoding(encoding):
        raise BigQueryCannotReadFileError(
            f"BigQuery cannot read a file in the encoding [{encoding}]."
        )
    if not is_big_query_valid_delimiter(separator, encoding):
        raise BigQueryCannotReadFileError(
            f"BigQuery cannot read a file with the separator [{separator!r}] in the "
            f"encoding [{encoding}]."
        )


def build_columns(*, header: list[str], has_header_row: bool) -> list[RawFileColumn]:
    """Returns the columns of a file whose first row is header. When every header name
    is a valid BigQuery column name and no two differ only in case, the external table
    uses the header names. Otherwise it uses c0, c1, and so on.
    """
    file_column_names = (
        header if has_header_row else [str(i + 1) for i in range(len(header))]
    )
    lowercase_names = [name.lower() for name in file_column_names]
    use_file_names = (
        has_header_row
        and all(_BIGQUERY_COLUMN_NAME_REGEX.match(name) for name in file_column_names)
        and len(set(lowercase_names)) == len(lowercase_names)
    )
    return [
        RawFileColumn(
            file_column_name=name,
            bigquery_column_name=name if use_file_names else f"c{i}",
        )
        for i, name in enumerate(file_column_names)
    ]


def build_external_config(
    *,
    gcs_uri: str,
    columns: list[RawFileColumn],
    separator: str,
    encoding: str,
    ignore_quotes: bool,
    has_header_row: bool,
) -> bigquery.ExternalConfig:
    """Returns the definition of an external table that reads every column of the
    file at gcs_uri as a STRING, and fails on any row that it cannot read.
    """
    external_config = bigquery.ExternalConfig(bigquery.ExternalSourceFormat.CSV)
    external_config.source_uris = [gcs_uri]
    external_config.autodetect = False
    external_config.max_bad_records = 0
    external_config.schema = [
        bigquery.SchemaField(column.bigquery_column_name, "STRING")
        for column in columns
    ]
    csv_options = bigquery.external_config.CSVOptions()
    csv_options.field_delimiter = separator
    csv_options.encoding = encoding
    csv_options.skip_leading_rows = 1 if has_header_row else 0
    csv_options.quote_character = "" if ignore_quotes else '"'
    csv_options.allow_quoted_newlines = not ignore_quotes
    csv_options.allow_jagged_rows = False
    external_config.csv_options = csv_options
    return external_config


def build_profile_query(
    *,
    source_table: str,
    columns: list[RawFileColumn],
    primary_key_columns: list[str],
) -> str:
    """Returns a query that profiles the raw data file that source_table reads. The
    query returns one row with position -1 for the row count and the primary key
    check, then one row for each column with the column's position, non-null count,
    distinct count, all its values when it has at most 20 distinct values, and
    otherwise its 5 most common values and its 5 most common value shapes.

    Args:
        source_table: The table to read in the query, such as the name of a temporary
            external table over the file.
        columns: The file's columns.
        primary_key_columns: File column names to check for duplicate keys and null
            key columns. An empty list skips the check.
    """
    by_file_name = {column.file_column_name: column for column in columns}
    unknown_columns = sorted(set(primary_key_columns) - set(by_file_name))
    if unknown_columns:
        raise ValueError(
            f"Columns {unknown_columns} are not in the file header "
            f"{list(by_file_name)}. Check the --primary-key-columns argument."
        )

    cells = ",\n        ".join(
        f"STRUCT({i} AS {_COL_POSITION}, "
        f"NULLIF(TRIM(`{column.bigquery_column_name}`), '') AS value)"
        for i, column in enumerate(columns)
    )
    positions = ", ".join(str(i) for i in range(len(columns)))
    key_columns = [
        by_file_name[name].bigquery_column_name for name in primary_key_columns
    ]
    if key_columns:
        key_struct = ", ".join(f"NULLIF(TRIM(`{c}`), '') AS `{c}`" for c in key_columns)
        duplicate_keys = (
            f"COUNT(*) - COUNT(DISTINCT TO_JSON_STRING(STRUCT({key_struct})))"
        )
        null_key_rows = (
            "COUNTIF("
            + " OR ".join(f"NULLIF(TRIM(`{c}`), '') IS NULL" for c in key_columns)
            + ")"
        )
    else:
        duplicate_keys = "CAST(NULL AS INT64)"
        null_key_rows = "CAST(NULL AS INT64)"

    return f"""
WITH cells AS (
    SELECT cell.*
    FROM {source_table}, UNNEST([
        {cells}
    ]) cell
),
value_counts AS (
    SELECT {_COL_POSITION}, value, COUNT(*) AS n
    FROM cells
    WHERE value IS NOT NULL
    GROUP BY {_COL_POSITION}, value
),
column_stats AS (
    SELECT {_COL_POSITION}, SUM(n) AS {_COL_NON_NULL}, COUNT(*) AS {_COL_DISTINCT}
    FROM value_counts
    GROUP BY {_COL_POSITION}
),
value_lists AS (
    SELECT
        {_COL_POSITION},
        STRING_AGG(
            FORMAT('%s (%d)', LEFT(value, {_MAX_VALUE_LENGTH}), n), ', '
            ORDER BY n DESC, value
            LIMIT {_MAX_LISTED_VALUES}
        ) AS {_COL_VALUES},
        STRING_AGG(
            FORMAT('%s (%d)', LEFT(value, {_MAX_VALUE_LENGTH}), n), ', '
            ORDER BY n DESC, value
            LIMIT {_MAX_COMMON_VALUES}
        ) AS {_COL_COMMON_VALUES}
    FROM value_counts
    GROUP BY {_COL_POSITION}
),
shape_counts AS (
    SELECT
        {_COL_POSITION},
        LEFT(
            REGEXP_REPLACE(REGEXP_REPLACE(value, r'[0-9]', '9'), r'[A-Za-z]', 'a'),
            {_MAX_SHAPE_LENGTH}
        ) AS shape,
        SUM(n) AS n
    FROM value_counts
    GROUP BY {_COL_POSITION}, shape
),
shape_lists AS (
    SELECT
        {_COL_POSITION},
        STRING_AGG(
            FORMAT('%s (%d)', shape, n), ', ' ORDER BY n DESC, shape
            LIMIT {_MAX_LISTED_SHAPES}
        ) AS {_COL_SHAPES},
        COUNT(*) AS {_COL_SHAPE_COUNT}
    FROM shape_counts
    GROUP BY {_COL_POSITION}
),
file_stats AS (
    SELECT
        COUNT(*) AS {_COL_ROWS},
        {duplicate_keys} AS {_COL_DUPLICATE_KEYS},
        {null_key_rows} AS {_COL_NULL_KEY_ROWS}
    FROM {source_table}
)
SELECT
    -1 AS {_COL_POSITION},
    {_COL_ROWS} AS {_COL_NON_NULL},
    {_COL_DUPLICATE_KEYS} AS {_COL_DISTINCT},
    CAST({_COL_NULL_KEY_ROWS} AS STRING) AS {_COL_VALUES},
    CAST(NULL AS STRING) AS {_COL_COMMON_VALUES},
    CAST(NULL AS STRING) AS {_COL_SHAPES},
    CAST(NULL AS INT64) AS {_COL_SHAPE_COUNT}
FROM file_stats
UNION ALL
SELECT
    {_COL_POSITION},
    IFNULL(column_stats.{_COL_NON_NULL}, 0),
    IFNULL(column_stats.{_COL_DISTINCT}, 0),
    IF(
        column_stats.{_COL_DISTINCT} <= {_MAX_LISTED_VALUES},
        value_lists.{_COL_VALUES},
        NULL
    ),
    IF(
        column_stats.{_COL_DISTINCT} > {_MAX_LISTED_VALUES},
        value_lists.{_COL_COMMON_VALUES},
        NULL
    ),
    IF(
        column_stats.{_COL_DISTINCT} > {_MAX_LISTED_VALUES},
        shape_lists.{_COL_SHAPES},
        NULL
    ),
    IF(
        column_stats.{_COL_DISTINCT} > {_MAX_LISTED_VALUES},
        shape_lists.{_COL_SHAPE_COUNT},
        NULL
    )
FROM UNNEST([{positions}]) AS {_COL_POSITION}
LEFT JOIN column_stats USING ({_COL_POSITION})
LEFT JOIN value_lists USING ({_COL_POSITION})
LEFT JOIN shape_lists USING ({_COL_POSITION})
"""


def format_profile_report(
    *,
    columns: list[RawFileColumn],
    primary_key_columns: list[str],
    result_rows: list[dict[str, str | int | None]],
) -> str:
    """Returns a text summary of the file, with one line per column, from the rows
    that the query from build_profile_query returns. A column prints all its values
    when the query listed them, and otherwise its most common values and value
    shapes.
    """
    rows_by_position = {int(str(row[_COL_POSITION])): row for row in result_rows}
    file_row = rows_by_position[-1]
    lines = [f"Rows: {file_row[_COL_NON_NULL]}"]
    if primary_key_columns:
        lines.append(
            f"Primary key [{', '.join(primary_key_columns)}]: "
            f"{file_row[_COL_DISTINCT]} duplicate keys, "
            f"{file_row[_COL_VALUES]} rows with a null key column"
        )
    lines.append("")
    for i, column in enumerate(columns):
        row = rows_by_position[i]
        line = (
            f"{column.file_column_name}: non-null {row[_COL_NON_NULL]}, "
            f"distinct {row[_COL_DISTINCT]}"
        )
        if row[_COL_VALUES] is not None:
            line += f", values: {row[_COL_VALUES]}"
        elif row[_COL_COMMON_VALUES] is not None:
            line += (
                f", most common: {row[_COL_COMMON_VALUES]}; "
                f"shapes ({row[_COL_SHAPE_COUNT]}): {row[_COL_SHAPES]}"
            )
        lines.append(line)
    return "\n".join(lines)


def profile_raw_data_file(
    *,
    project_id: str,
    gcs_path: GcsfsFilePath,
    separator: str,
    encoding: str,
    ignore_quotes: bool,
    custom_line_terminator: str | None,
    has_header_row: bool,
    primary_key_columns: list[str],
    table_definition_path: str | None,
) -> str:
    """Prints the header of the raw data file at gcs_path, then returns its profile
    report. Raises RawFileHeaderNotFoundError when it cannot find the end of the
    header row, and BigQueryCannotReadFileError when BigQuery cannot read the file.
    """
    if any(part in gcs_path.bucket_name for part in _BLOCKED_STATE_BUCKET_PARTS):
        raise ValueError(
            f"Bucket [{gcs_path.bucket_name}] holds US_ME or US_CA raw data, which "
            f"this script must not read."
        )
    blob = (
        storage.Client(project=project_id)
        .bucket(gcs_path.bucket_name)
        .blob(gcs_path.blob_name)
    )
    start_bytes = blob.download_as_bytes(start=0, end=HEADER_READ_BYTES - 1)
    header = find_header(
        start_bytes=start_bytes,
        is_whole_file=len(start_bytes) < HEADER_READ_BYTES,
        encoding=encoding,
        separator=separator,
        custom_line_terminator=custom_line_terminator,
        ignore_quotes=ignore_quotes,
    )
    columns = build_columns(header=header, has_header_row=has_header_row)
    header_label = "Header" if has_header_row else "Columns in the first row"
    column_names = ", ".join(column.file_column_name for column in columns)
    print(f"{header_label} ({len(columns)} columns): {column_names}")
    if len(columns) == 1:
        print(
            f"Warning: the first row has only one column. Check that the file's "
            f"separator is [{separator}]."
        )
    if any(c.bigquery_column_name != c.file_column_name for c in columns):
        print(
            "The external table names the columns c0, c1, and so on, in this order, "
            "because the file's names are not all valid BigQuery column names."
        )

    query = build_profile_query(
        source_table=EXTERNAL_TABLE_NAME,
        columns=columns,
        primary_key_columns=primary_key_columns,
    )
    check_big_query_can_read_file(
        separator=separator,
        encoding=encoding,
        custom_line_terminator=custom_line_terminator,
    )

    external_config = build_external_config(
        gcs_uri=gcs_path.uri(),
        columns=columns,
        separator=separator,
        encoding=to_big_query_valid_encoding(encoding),
        ignore_quotes=ignore_quotes,
        has_header_row=has_header_row,
    )
    if table_definition_path:
        with open(table_definition_path, "w", encoding="utf-8") as f:
            json.dump(external_config.to_api_repr(), f, indent=2)
        print(f"Wrote the external table definition to [{table_definition_path}].")

    job_config = bigquery.QueryJobConfig(
        table_definitions={EXTERNAL_TABLE_NAME: external_config}
    )
    try:
        query_job = bigquery.Client(project=project_id).query(
            query, job_config=job_config
        )
        result_rows = [dict(row.items()) for row in query_job.result()]
    except google_api_exceptions.GoogleAPICallError as e:
        raise BigQueryCannotReadFileError(
            f"BigQuery could not read the file: {e.message}"
        ) from e
    return format_profile_report(
        columns=columns,
        primary_key_columns=primary_key_columns,
        result_rows=result_rows,
    )


def _parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--gcs-path", required=True)
    parser.add_argument("--project-id", default=GCP_PROJECT_STAGING)
    parser.add_argument("--separator", required=True)
    parser.add_argument("--encoding", required=True)
    parser.add_argument("--ignore-quotes", required=True, type=str_to_bool)
    parser.add_argument("--custom-line-terminator")
    parser.add_argument("--has-header-row", default=True, type=str_to_bool)
    parser.add_argument("--primary-key-columns", nargs="+", default=[])
    parser.add_argument("--write-table-definition")
    return parser.parse_args()


def main() -> None:
    args = _parse_arguments()
    try:
        report = profile_raw_data_file(
            project_id=args.project_id,
            gcs_path=GcsfsFilePath.from_absolute_path(args.gcs_path),
            separator=decode_escape_sequences(args.separator),
            encoding=args.encoding,
            ignore_quotes=args.ignore_quotes,
            custom_line_terminator=(
                decode_escape_sequences(args.custom_line_terminator)
                if args.custom_line_terminator
                else None
            ),
            has_header_row=args.has_header_row,
            primary_key_columns=args.primary_key_columns,
            table_definition_path=args.write_table_definition,
        )
    except RawFileHeaderNotFoundError as e:
        print(str(e))
        sys.exit(EXIT_CODE_HEADER_NOT_FOUND)
    except BigQueryCannotReadFileError as e:
        print(str(e))
        sys.exit(EXIT_CODE_BIGQUERY_CANNOT_READ_FILE)
    print(report)


if __name__ == "__main__":
    main()
