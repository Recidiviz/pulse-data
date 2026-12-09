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
"""Tests for profile_raw_data_file_in_bigquery."""
import unittest

from google.cloud import bigquery

from recidiviz.big_query.big_query_address import BigQueryAddress
from recidiviz.tests.big_query.big_query_emulator_test_case import (
    BigQueryEmulatorTestCase,
)
from recidiviz.tools.ingest.development.profile_raw_data_file_in_bigquery import (
    BigQueryCannotReadFileError,
    RawFileColumn,
    RawFileHeaderNotFoundError,
    build_columns,
    build_external_config,
    build_profile_query,
    check_big_query_can_read_file,
    decode_escape_sequences,
    find_header,
    format_profile_report,
    read_header,
)
from recidiviz.utils import metadata

_RAW_FILE_ADDRESS = BigQueryAddress(dataset_id="raw_file", table_id="offenders")


class TestReadHeader(unittest.TestCase):
    """Tests for read_header."""

    def test_read_header_quoted_names(self) -> None:
        self.assertEqual(
            ["ID", "NOTE, LONG"],
            read_header(
                text='"ID","NOTE, LONG"\r\n1,"moved, then left"\r\n',
                separator=",",
                custom_line_terminator=None,
                ignore_quotes=False,
            ),
        )

    def test_read_header_ignore_quotes(self) -> None:
        self.assertEqual(
            ["ID", "NOTE"],
            read_header(
                text="ID|NOTE\n1|moved\n",
                separator="|",
                custom_line_terminator=None,
                ignore_quotes=True,
            ),
        )

    def test_read_header_custom_line_terminator(self) -> None:
        self.assertEqual(
            ["ID", "NOTE"],
            read_header(
                text="ID‡NOTE†1‡line one\nline two†",
                separator="‡",
                custom_line_terminator="†",
                ignore_quotes=True,
            ),
        )


class TestFindHeader(unittest.TestCase):
    """Tests for find_header."""

    def test_find_header_strips_byte_order_mark(self) -> None:
        self.assertEqual(
            ["ID", "NOTE"],
            find_header(
                start_bytes="\ufeffID|NOTE\n1|moved\n".encode("utf-8"),
                is_whole_file=False,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator=None,
                ignore_quotes=False,
            ),
        )

    def test_find_header_custom_line_terminator_with_newline(self) -> None:
        self.assertEqual(
            ["ID", "NOTE"],
            find_header(
                start_bytes="ID|NOTE†\n1|moved†\n".encode("utf-8"),
                is_whole_file=False,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator="†\n",
                ignore_quotes=True,
            ),
        )

    def test_find_header_no_line_terminator(self) -> None:
        with self.assertRaisesRegex(
            RawFileHeaderNotFoundError,
            r"^Found no line terminator \['†'\] in the first 23 bytes of the file. "
            r"Check the --custom-line-terminator argument against the state's raw "
            r"data config.$",
        ):
            find_header(
                start_bytes="ID|NOTE\n1|moved\n2|left\n".encode("utf-8"),
                is_whole_file=False,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator="†",
                ignore_quotes=True,
            )

    def test_find_header_whole_file_with_wrong_line_terminator(self) -> None:
        with self.assertRaisesRegex(
            RawFileHeaderNotFoundError,
            r"^Found no line terminator \['†'\] in the first 16 bytes of the file. "
            r"Check the --custom-line-terminator argument against the state's raw "
            r"data config.$",
        ):
            find_header(
                start_bytes="ID|NOTE\n1|moved\n".encode("utf-8"),
                is_whole_file=True,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator="†",
                ignore_quotes=True,
            )

    def test_find_header_quoted_names_with_newline_terminator(self) -> None:
        self.assertEqual(
            ["ID", "NOTE, LONG"],
            find_header(
                start_bytes=b'"ID"|"NOTE, LONG"\n1|"moved"\n',
                is_whole_file=False,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator="\n",
                ignore_quotes=False,
            ),
        )

    def test_find_header_whole_file_without_line_terminator(self) -> None:
        self.assertEqual(
            ["ID", "NOTE"],
            find_header(
                start_bytes=b"ID|NOTE",
                is_whole_file=True,
                encoding="UTF-8",
                separator="|",
                custom_line_terminator=None,
                ignore_quotes=False,
            ),
        )


class TestDecodeEscapeSequences(unittest.TestCase):
    """Tests for decode_escape_sequences."""

    def test_decode_escape_sequences(self) -> None:
        self.assertEqual("†\n", decode_escape_sequences("†\\n"))
        self.assertEqual("\t", decode_escape_sequences("\\t"))
        self.assertEqual("‡", decode_escape_sequences("‡"))


class TestCheckBigQueryCanReadFile(unittest.TestCase):
    """Tests for check_big_query_can_read_file."""

    def test_check_big_query_can_read_file_newline_terminator(self) -> None:
        check_big_query_can_read_file(
            separator="|", encoding="UTF-8", custom_line_terminator="\n"
        )

    def test_check_big_query_can_read_file_encoding_alias(self) -> None:
        check_big_query_can_read_file(
            separator="|", encoding="latin-1", custom_line_terminator=None
        )

    def test_check_big_query_can_read_file_custom_line_terminator(self) -> None:
        with self.assertRaisesRegex(
            BigQueryCannotReadFileError,
            r"^BigQuery cannot read a file with the custom line terminator "
            r"\['†\\n'\].$",
        ):
            check_big_query_can_read_file(
                separator="|", encoding="UTF-8", custom_line_terminator="†\n"
            )

    def test_check_big_query_can_read_file_multi_byte_separator(self) -> None:
        with self.assertRaisesRegex(
            BigQueryCannotReadFileError,
            r"^BigQuery cannot read a file with the separator \['‡'\] in the "
            r"encoding \[UTF-8\].$",
        ):
            check_big_query_can_read_file(
                separator="‡", encoding="UTF-8", custom_line_terminator=None
            )


class TestBuildColumns(unittest.TestCase):
    """Tests for build_columns."""

    def test_build_columns_valid_names(self) -> None:
        self.assertEqual(
            [
                RawFileColumn(file_column_name="ID", bigquery_column_name="ID"),
                RawFileColumn(file_column_name="NOTE", bigquery_column_name="NOTE"),
            ],
            build_columns(header=["ID", "NOTE"], has_header_row=True),
        )

    def test_build_columns_invalid_name_uses_positions(self) -> None:
        self.assertEqual(
            [
                RawFileColumn(file_column_name="ID", bigquery_column_name="c0"),
                RawFileColumn(
                    file_column_name="RELEASE DATE", bigquery_column_name="c1"
                ),
            ],
            build_columns(header=["ID", "RELEASE DATE"], has_header_row=True),
        )

    def test_build_columns_names_differ_only_in_case(self) -> None:
        self.assertEqual(
            ["c0", "c1"],
            [
                column.bigquery_column_name
                for column in build_columns(header=["Id", "ID"], has_header_row=True)
            ],
        )

    def test_build_columns_no_header_row(self) -> None:
        self.assertEqual(
            [
                RawFileColumn(file_column_name="1", bigquery_column_name="c0"),
                RawFileColumn(file_column_name="2", bigquery_column_name="c1"),
            ],
            build_columns(header=["10482", "A"], has_header_row=False),
        )


class TestBuildExternalConfig(unittest.TestCase):
    """Tests for build_external_config."""

    def test_build_external_config(self) -> None:
        config = build_external_config(
            gcs_uri="gs://bucket/raw_offenders.csv",
            columns=build_columns(header=["ID", "NOTE"], has_header_row=True),
            separator="|",
            encoding="UTF-8",
            ignore_quotes=True,
            has_header_row=True,
        )
        csv_options = config.to_api_repr()["csvOptions"]
        self.assertEqual("|", csv_options["fieldDelimiter"])
        self.assertEqual("1", csv_options["skipLeadingRows"])
        self.assertEqual("", csv_options["quote"])
        self.assertFalse(csv_options["allowQuotedNewlines"])
        self.assertEqual(0, config.max_bad_records)
        self.assertEqual(
            [("ID", "STRING"), ("NOTE", "STRING")],
            [(field.name, field.field_type) for field in config.schema],
        )


class TestBuildProfileQuery(unittest.TestCase):
    """Tests for the argument checks of build_profile_query."""

    def test_build_profile_query_unknown_column(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Columns \['OFFENDER_ID'\] are not in the file header \['ID'\]. "
            r"Check the --primary-key-columns argument.$",
        ):
            build_profile_query(
                source_table="raw",
                columns=build_columns(header=["ID"], has_header_row=True),
                primary_key_columns=["OFFENDER_ID"],
            )


class TestBuildProfileQueryInEmulator(BigQueryEmulatorTestCase):
    """Tests the results of the build_profile_query query."""

    def _query_for_table(
        self, *, header: list[str], primary_key_columns: list[str]
    ) -> str:
        return build_profile_query(
            source_table=_RAW_FILE_ADDRESS.to_project_specific_address(
                metadata.project_id()
            ).format_address_for_query(),
            columns=build_columns(header=header, has_header_row=True),
            primary_key_columns=primary_key_columns,
        )

    def test_build_profile_query_lists_all_values(self) -> None:
        self.create_mock_table(
            _RAW_FILE_ADDRESS,
            [
                bigquery.SchemaField("ID", "STRING"),
                bigquery.SchemaField("STATUS", "STRING"),
                # END is a reserved word in BigQuery SQL.
                bigquery.SchemaField("END", "STRING"),
            ],
        )
        self.load_rows_into_table(
            _RAW_FILE_ADDRESS,
            [
                {"ID": "10482", "STATUS": "A", "END": ""},
                # Same key as the row above.
                {"ID": "10482", "STATUS": "A", "END": ""},
                {"ID": "20931", "STATUS": "I", "END": ""},
                # Empty key.
                {"ID": "", "STATUS": "A", "END": ""},
            ],
        )
        self.run_query_test(
            self._query_for_table(
                header=["ID", "STATUS", "END"], primary_key_columns=["ID"]
            ),
            expected_result=[
                # Row count, duplicate keys, and rows with a null key column.
                {
                    "pos": -1,
                    "non_null": 4,
                    "distinct_values": 1,
                    "listed_values": "1",
                    "common_values": None,
                    "top_shapes": None,
                    "shape_count": None,
                },
                {
                    "pos": 0,
                    "non_null": 3,
                    "distinct_values": 2,
                    "listed_values": "10482 (2), 20931 (1)",
                    "common_values": None,
                    "top_shapes": None,
                    "shape_count": None,
                },
                {
                    "pos": 1,
                    "non_null": 4,
                    "distinct_values": 2,
                    "listed_values": "A (3), I (1)",
                    "common_values": None,
                    "top_shapes": None,
                    "shape_count": None,
                },
                {
                    "pos": 2,
                    "non_null": 0,
                    "distinct_values": 0,
                    "listed_values": None,
                    "common_values": None,
                    "top_shapes": None,
                    "shape_count": None,
                },
            ],
            enforce_order=False,
        )

    def test_build_profile_query_more_than_20_values(self) -> None:
        self.create_mock_table(
            _RAW_FILE_ADDRESS, [bigquery.SchemaField("CODE", "STRING")]
        )
        self.load_rows_into_table(
            _RAW_FILE_ADDRESS,
            [
                {"CODE": "A01"},
                {"CODE": "A02"},
                {"CODE": "A03"},
                {"CODE": "A04"},
                {"CODE": "A05"},
                {"CODE": "A06"},
                {"CODE": "A07"},
                {"CODE": "A08"},
                {"CODE": "A09"},
                {"CODE": "A10"},
                {"CODE": "A11"},
                {"CODE": "A12"},
                {"CODE": "A13"},
                {"CODE": "A14"},
                {"CODE": "A15"},
                {"CODE": "A16"},
                {"CODE": "A17"},
                {"CODE": "A18"},
                {"CODE": "A19"},
                {"CODE": "A20"},
                {"CODE": "B99"},
                {"CODE": "B99"},
            ],
        )
        self.run_query_test(
            self._query_for_table(header=["CODE"], primary_key_columns=[]),
            expected_result=[
                {
                    "pos": -1,
                    "non_null": 22,
                    "distinct_values": None,
                    "listed_values": None,
                    "common_values": None,
                    "top_shapes": None,
                    "shape_count": None,
                },
                # 21 distinct values, so the query lists the 5 most common values
                # and the shapes, not all values.
                {
                    "pos": 0,
                    "non_null": 22,
                    "distinct_values": 21,
                    "listed_values": None,
                    "common_values": "B99 (2), A01 (1), A02 (1), A03 (1), A04 (1)",
                    "top_shapes": "a99 (22)",
                    "shape_count": 1,
                },
            ],
            enforce_order=False,
        )


class TestFormatProfileReport(unittest.TestCase):
    """Tests for format_profile_report."""

    def test_format_profile_report(self) -> None:
        columns = build_columns(
            header=["ID", "STATUS", "RELEASE_DATE"], has_header_row=True
        )
        result_rows: list[dict[str, str | int | None]] = [
            {
                "pos": -1,
                "non_null": 30,
                "distinct_values": 1,
                "listed_values": "0",
                "common_values": None,
                "top_shapes": None,
                "shape_count": None,
            },
            {
                "pos": 0,
                "non_null": 30,
                "distinct_values": 29,
                "listed_values": None,
                "common_values": "10482 (2), 10483 (1)",
                "top_shapes": "99999 (30)",
                "shape_count": 1,
            },
            {
                "pos": 1,
                "non_null": 30,
                "distinct_values": 1,
                "listed_values": "A (30)",
                "common_values": None,
                "top_shapes": None,
                "shape_count": None,
            },
            {
                "pos": 2,
                "non_null": 0,
                "distinct_values": 0,
                "listed_values": None,
                "common_values": None,
                "top_shapes": None,
                "shape_count": None,
            },
        ]
        self.assertEqual(
            "Rows: 30\n"
            "Primary key [ID]: 1 duplicate keys, 0 rows with a null key column\n"
            "\n"
            "ID: non-null 30, distinct 29, most common: 10482 (2), 10483 (1); "
            "shapes (1): 99999 (30)\n"
            "STATUS: non-null 30, distinct 1, values: A (30)\n"
            "RELEASE_DATE: non-null 0, distinct 0",
            format_profile_report(
                columns=columns, primary_key_columns=["ID"], result_rows=result_rows
            ),
        )
