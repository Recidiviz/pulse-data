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
"""Tests for profile_raw_data_file."""
import unittest

from recidiviz.tools.ingest.development.profile_raw_data_file import (
    build_profile_report,
    read_rows,
)


class TestReadRows(unittest.TestCase):
    """Tests for read_rows."""

    def test_read_rows_quoted_field_holds_separator(self) -> None:
        self.assertEqual(
            [["ID", "NOTE"], ["1", "moved, then left"], ["2", "none"]],
            read_rows(
                text='"ID","NOTE"\r\n1,"moved, then left"\r\n2,none\r\n',
                separator=",",
                custom_line_terminator=None,
                ignore_quotes=False,
            ),
        )

    def test_read_rows_custom_line_terminator(self) -> None:
        self.assertEqual(
            [["ID", "NOTE"], ["1", 'line "one\nline two'], ["2", "none"]],
            read_rows(
                text='ID‡NOTE†1‡line "one\nline two†2‡none†',
                separator="‡",
                custom_line_terminator="†",
                ignore_quotes=True,
            ),
        )


class TestBuildProfileReport(unittest.TestCase):
    """Tests for build_profile_report."""

    def test_build_profile_report(self) -> None:
        rows = [
            ["OFFENDER_ID", "SEQ", "STATUS", "LAST_NAME", "RELEASE_DATE"],
            ["10482", "1", "A", "Doe", ""],
            # Same key as the row above.
            ["10482", "1", "I", "Doe", ""],
            # Null SEQ.
            ["20931", "", "A", "Roe", ""],
            ["33107", "1", "I", "Roe", " "],
            # Too few fields, so the report leaves this row out of the column and
            # key counts.
            ["41250", "1"],
        ]
        # OFFENDER_ID prints shapes because its values do not repeat enough.
        # LAST_NAME prints shapes because it is in hide_values_columns.
        expected = """Rows: 5, columns: 5, rows with a field count that differs from the header: 1
Primary key [OFFENDER_ID, SEQ]: 1 duplicate keys, 1 rows with a null key column

OFFENDER_ID: non-null 4, distinct 3, shapes: 99999 (4)
SEQ: non-null 3, distinct 1, values: 1 (3)
STATUS: non-null 4, distinct 2, values: A (2), I (2)
LAST_NAME: non-null 4, distinct 2, shapes: aaa (4)
RELEASE_DATE: non-null 0, distinct 0"""
        self.assertEqual(
            expected,
            build_profile_report(
                rows=rows,
                primary_key_columns=["OFFENDER_ID", "SEQ"],
                hide_values_columns=["LAST_NAME"],
            ),
        )

    def test_build_profile_report_unknown_column(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Columns \['LAST_NME'\] are not in the file header \['OFFENDER_ID'\]\. "
            r"Check the --primary-key-columns and --hide-values-columns arguments\.$",
        ):
            build_profile_report(
                rows=[["OFFENDER_ID"], ["10482"]],
                primary_key_columns=[],
                hide_values_columns=["LAST_NME"],
            )
