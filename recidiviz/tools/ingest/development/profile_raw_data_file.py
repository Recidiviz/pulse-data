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
"""Prints a one-line summary of each column in a local raw data file, to help write
the file's raw data config.

A column prints its values only when it has a small set of values that repeat.
Every other column prints value shapes, where each digit becomes 9 and each letter
becomes a, so the output does not print names, IDs, or free text.

Example usage:
    python -m recidiviz.tools.ingest.development.profile_raw_data_file \
        --file-path ~/data/raw_offenders.csv \
        --separator '|' \
        --encoding UTF-8 \
        --ignore-quotes False \
        [--custom-line-terminator '†'] \
        [--primary-key-columns OFFENDER_ID] \
        [--hide-values-columns LAST_NAME COMMENTS]
"""
import argparse
import collections
import csv
import io
import re

from recidiviz.utils.params import str_to_bool

_DIGIT_REGEX = re.compile(r"\d")
_LETTER_REGEX = re.compile(r"[A-Za-z]")
_MAX_SHAPE_LENGTH = 30
_MAX_LISTED_SHAPES = 5
_MAX_LISTED_VALUES = 20
_UNICODE_REPLACEMENT_CHARACTER = "�"


def value_shape(value: str) -> str:
    """Returns value with each digit replaced by 9 and each letter replaced by a."""
    return _LETTER_REGEX.sub("a", _DIGIT_REGEX.sub("9", value))[:_MAX_SHAPE_LENGTH]


def read_rows(
    *,
    text: str,
    separator: str,
    custom_line_terminator: str | None,
    ignore_quotes: bool,
) -> list[list[str]]:
    """Returns the rows of a raw data file, header row first, as lists of fields.
    The arguments match the separator, custom_line_terminator, and ignore_quotes
    config settings.
    """
    if not ignore_quotes:
        reader = csv.reader(io.StringIO(text, newline=""), delimiter=separator)
        return [row for row in reader if row]
    lines = text.split(custom_line_terminator or "\n")
    return [line.rstrip("\r").split(separator) for line in lines if line.strip("\r\n")]


def _format_counts(counter: collections.Counter[str], max_items: int) -> str:
    items = [f"{value} ({count})" for value, count in counter.most_common(max_items)]
    if len(counter) > max_items:
        items.append(f"{len(counter) - max_items} more")
    return ", ".join(items)


def build_profile_report(
    *,
    rows: list[list[str]],
    primary_key_columns: list[str],
    hide_values_columns: list[str],
) -> str:
    """Returns a text summary of the file, with one line per column.

    Args:
        rows: The rows of the file, header row first.
        primary_key_columns: Columns to check for duplicate keys and null key
            columns. An empty list skips the check.
        hide_values_columns: Columns that print shapes and never values, such as
            name columns with few distinct values.
    """
    header = [name.strip() for name in rows[0]]
    unknown_columns = sorted(
        set(primary_key_columns + hide_values_columns) - set(header)
    )
    if unknown_columns:
        raise ValueError(
            f"Columns {unknown_columns} are not in the file header {header}. Check "
            f"the --primary-key-columns and --hide-values-columns arguments."
        )

    data_rows = [row for row in rows[1:] if len(row) == len(header)]
    lines = [
        f"Rows: {len(rows) - 1}, columns: {len(header)}, rows with a field count "
        f"that differs from the header: {len(rows) - 1 - len(data_rows)}"
    ]
    if primary_key_columns:
        key_indexes = [header.index(column) for column in primary_key_columns]
        keys = [tuple(row[i].strip() for i in key_indexes) for row in data_rows]
        lines.append(
            f"Primary key [{', '.join(primary_key_columns)}]: "
            f"{len(keys) - len(set(keys))} duplicate keys, "
            f"{sum('' in key for key in keys)} rows with a null key column"
        )

    lines.append("")
    for index, column in enumerate(header):
        value_counts = collections.Counter(
            value for row in data_rows if (value := row[index].strip())
        )
        non_null_count = sum(value_counts.values())
        line = f"{column}: non-null {non_null_count}, distinct {len(value_counts)}"
        if not value_counts:
            lines.append(line)
            continue
        # Columns of unique values, such as IDs and names, fail the repeat check.
        if (
            column not in hide_values_columns
            and len(value_counts) <= _MAX_LISTED_VALUES
            and non_null_count >= 2 * len(value_counts)
        ):
            lines.append(
                f"{line}, values: {_format_counts(value_counts, _MAX_LISTED_VALUES)}"
            )
            continue
        shape_counts: collections.Counter[str] = collections.Counter()
        for value, count in value_counts.items():
            shape_counts[value_shape(value)] += count
        lines.append(
            f"{line}, shapes: {_format_counts(shape_counts, _MAX_LISTED_SHAPES)}"
        )
    return "\n".join(lines)


def _parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--file-path", required=True)
    parser.add_argument("--separator", required=True)
    parser.add_argument("--encoding", required=True)
    parser.add_argument("--ignore-quotes", required=True, type=str_to_bool)
    parser.add_argument("--custom-line-terminator")
    parser.add_argument("--primary-key-columns", nargs="+", default=[])
    parser.add_argument("--hide-values-columns", nargs="+", default=[])
    return parser.parse_args()


def main() -> None:
    args = _parse_arguments()
    with open(
        args.file_path, encoding=args.encoding, errors="replace", newline=""
    ) as f:
        text = f.read()
    print(
        f"Characters not valid in {args.encoding}: "
        f"{text.count(_UNICODE_REPLACEMENT_CHARACTER)}"
    )
    rows = read_rows(
        text=text,
        separator=args.separator,
        custom_line_terminator=args.custom_line_terminator,
        ignore_quotes=args.ignore_quotes,
    )
    print(
        build_profile_report(
            rows=rows,
            primary_key_columns=args.primary_key_columns,
            hide_values_columns=args.hide_values_columns,
        )
    )


if __name__ == "__main__":
    main()
