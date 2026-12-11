# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2020 Recidiviz, Inc.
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
"""Test for direct_ingest_raw_file_header_reader.py"""
import datetime
import io
import os
import re
import unittest
from unittest.mock import MagicMock, patch

import attr

from recidiviz.cloud_storage.gcsfs_path import GcsfsFilePath
from recidiviz.common.constants.states import StateCode
from recidiviz.ingest.direct.raw_data.direct_ingest_raw_file_header_reader import (
    MAX_CUSTOM_LINE_TERMINATOR_SCAN_SIZE,
    DirectIngestRawFileHeaderReader,
    read_csv_first_row,
)
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRegionRawFileConfig,
    RawTableColumnFieldType,
    RawTableColumnInfo,
)
from recidiviz.tests.cloud_storage.fake_gcs_file_system import FakeGCSFileSystem
from recidiviz.tests.ingest.direct import direct_ingest_fixtures
from recidiviz.tests.ingest.direct import fake_regions as fake_regions_module
from recidiviz.tests.utils.test_utils import assert_group_contains_regex


class ValidateRawFileColumnHeadersTest(unittest.TestCase):
    """Tests for normalize_and_validate_column_headers"""

    def setUp(self) -> None:
        self.fs = FakeGCSFileSystem()

        self.state_code = "us_xx"
        file_tag = "tagCustomLineTerminatorNonUTF8"
        self.file_path = self._get_and_register_csv_gcs_path(file_tag, suffix=".txt")

        self.region_raw_file_config = DirectIngestRegionRawFileConfig(
            region_code="us_xx", region_module=fake_regions_module
        )
        self.default_file_config = self.region_raw_file_config.raw_file_configs[
            file_tag
        ]
        self.filename_parts = MagicMock()
        self.filename_parts.utc_upload_datetime = datetime.datetime.now(tz=datetime.UTC)
        self.filename_patcher = patch(
            "recidiviz.ingest.direct.raw_data.direct_ingest_raw_file_header_reader.filename_parts_from_path",
            return_value=self.filename_parts,
        ).start()
        self.addCleanup(self.filename_patcher.stop)

    def test_no_valid_columns(self) -> None:

        header_reader = DirectIngestRawFileHeaderReader(
            self.fs, self.region_raw_file_config.raw_file_configs["tagNoCols"]
        )

        with self.assertRaisesRegex(
            ValueError,
            r"Found raw file config \[tagNoCols\] that had no valid columns at \[.*\]",
        ):
            header_reader.read_and_validate_column_headers(self.file_path)

    def test_no_valid_encoding(self) -> None:
        updated_file_config = attr.evolve(
            self.default_file_config, encoding="utf-32-le"
        )
        header_reader = DirectIngestRawFileHeaderReader(self.fs, updated_file_config)

        with self.assertRaisesRegex(ValueError, r"Unable to read path"):
            header_reader.read_and_validate_column_headers(self.file_path)

    def test_custom_line_terminator(self) -> None:
        header_reader = DirectIngestRawFileHeaderReader(
            self.fs, self.default_file_config
        )

        result = header_reader.read_and_validate_column_headers(self.file_path)

        self.assertEqual(result, ["PRIMARY_COL1", "COL2", "COL3", "COL4"])

    def test_wrong_line_terminator(self) -> None:
        updated_file_config = attr.evolve(
            self.default_file_config, custom_line_terminator="^"
        )

        header_reader = DirectIngestRawFileHeaderReader(self.fs, updated_file_config)

        with self.assertRaisesRegex(
            ValueError,
            r"Found at least four times more columns in the first row of the raw file",
        ):
            header_reader.read_and_validate_column_headers(self.file_path)

    def test_too_long(self) -> None:
        file_tag = "tagColumnRenamed"
        file_config = attr.evolve(
            self.region_raw_file_config.raw_file_configs[file_tag],
            custom_line_terminator="00",
            separator="@",
        )
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaisesRegex(
            ValueError,
            re.escape(
                "Found a column longer than max column length of [300]. This typically is an indication that the file was sent with the wrong delimiters, line terminators or encoding which meant we could not properly parse the file."
            ),
        ):
            header_reader.read_and_validate_column_headers(file_path)

    def test_wrong_column_separator(self) -> None:
        updated_file_config = attr.evolve(self.default_file_config, separator="#")

        header_reader = DirectIngestRawFileHeaderReader(self.fs, updated_file_config)

        with assert_group_contains_regex(
            "CSV Headers did not match specification in raw file config",
            [
                (
                    ValueError,
                    r"Column name \[PRIMARY_COL1_COL2_COL3_COL4\] not found in config for \[tagCustomLineTerminatorNonUTF8\]\.",
                ),
                (
                    ValueError,
                    r"Columns \[.*\] found in config for \[tagCustomLineTerminatorNonUTF8\] were not found in the raw data file",
                ),
            ],
        ):
            header_reader.read_and_validate_column_headers(self.file_path)

    def test_empty_file(self) -> None:
        file_tag = "tagFullyEmptyFile"
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(
            self.fs, self.default_file_config
        )

        with self.assertRaisesRegex(
            ValueError,
            r"empty, contains an empty first line, or does not contain valid rows",
        ):
            header_reader.read_and_validate_column_headers(file_path)

    def test_empty_first_line(self) -> None:
        file_tag = "tagEmptyFirstLine"
        file_path = self._get_and_register_csv_gcs_path(file_tag)
        # Re-use basic data config
        file_config = self.region_raw_file_config.raw_file_configs["tagBasicData"]

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaisesRegex(ValueError, r"contains an empty first line"):
            header_reader.read_and_validate_column_headers(file_path)

    def test_multibyte_raw_file_alternate_separator_and_encoding(self) -> None:
        file_tag = "tagDoubleDaggerWINDOWS1252"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["PRIMARY_COL1", "COL2", "COL3", "COL4"])

    def test_alternate_separator_and_encoding_containing_newline(self) -> None:
        """This file does not have a header row and has a \n character in the first row"""
        file_tag = "tagDoubleDaggerWINDOWS1252InferCols"
        file_config = self.region_raw_file_config.raw_file_configs[
            "tagDoubleDaggerWINDOWS1252"
        ]
        file_config = attr.evolve(file_config, infer_columns_from_config=True)
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["PRIMARY_COL1", "COL2", "COL3", "COL4"])

    def test_column_capitalization_doesnt_match_config(self) -> None:
        file_tag = "tagColCapsDoNotMatchConfig"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["COL1", "COL_2", "Col3"])

    def test_infer_columns_unexpected_header_row(self) -> None:
        file_tag = "tagFileConfigHeadersUnexpectedHeader"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaises(ValueError) as context:
            header_reader.read_and_validate_column_headers(file_path)
        self.assertEqual(
            "Found unexpected header row in the CSV for [tagFileConfigHeadersUnexpectedHeader]: "
            "[3] of [3] non-empty values in the first row match expected column names "
            "[COL1, COL2, COL3]. Please remove the header row from the CSV.",
            str(context.exception),
        )

    def test_infer_columns_data_value_matches_one_column_name(self) -> None:
        file_tag = "tagFileConfigHeadersUnexpectedHeader"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._register_csv_contents(
            file_tag, "value1,COL2,value3\nvalue4,value5,value6\n"
        )

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["COL1", "COL2", "COL3"])

    def test_infer_columns_partial_header_row(self) -> None:
        file_tag = "tagFileConfigHeadersUnexpectedHeader"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._register_csv_contents(
            file_tag, "COL1,COL2,RENAMED_COL\nvalue1,value2,value3\n"
        )

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaisesRegex(
            ValueError,
            r"^Found unexpected header row in the CSV for "
            r"\[tagFileConfigHeadersUnexpectedHeader\]: \[2\] of \[3\] non-empty values "
            r"in the first row match expected column names \[COL1, COL2\]. "
            r"Please remove the header row from the CSV.$",
        ):
            header_reader.read_and_validate_column_headers(file_path)

    def test_infer_columns_single_match_in_sparse_row_not_flagged(self) -> None:
        file_tag = "tagFileConfigHeadersUnexpectedHeader"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._register_csv_contents(
            file_tag, "COL1,,\nvalue1,value2,value3\n"
        )

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["COL1", "COL2", "COL3"])

    def test_infer_columns_invalid_bq_header_chars(self) -> None:
        file_tag = "tagInvalidBQHeaderChars"
        file_config = self.region_raw_file_config.raw_file_configs[
            "tagFileConfigHeadersUnexpectedHeader"
        ]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["COL1", "COL2", "COL3"])

    def test_headers_normalized_for_bq(self) -> None:
        file_tag = "tagInvalidCharacters"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)
        result = header_reader.read_and_validate_column_headers(file_path)

        self.assertEqual(result, ["COL_1", "_COL2", "_3COL", "_4_COL"])

    def test_headers_not_found_in_config(self) -> None:
        file_tag = "tagNormalizationConflict"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaisesRegex(
            ValueError,
            r"Found at least four times more columns in the first row of the raw file ",
        ):
            header_reader.read_and_validate_column_headers(file_path)

    def test_headers_not_found_allow_incomplete_config(self) -> None:
        file_tag = "tagBasicData"
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        updated_file_config = attr.evolve(
            file_config,
            columns=[
                RawTableColumnInfo(
                    name="COL1",
                    state_code=StateCode.US_XX,
                    file_tag=file_tag,
                    description="is primary key",
                    field_type=RawTableColumnFieldType.STRING,
                    is_pii=False,
                ),
            ],
        )

        header_reader = DirectIngestRawFileHeaderReader(
            self.fs, updated_file_config, infer_schema_from_csv=True
        )

        result = header_reader.read_and_validate_column_headers(file_path)
        self.assertEqual(result, ["COL1", "COL2", "COL3"])

    def test_infer_headers_mismatched_column_count(self) -> None:
        file_tag = "tagInvalidFileConfigHeaders"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaisesRegex(
            ValueError,
            r".*Make sure all expected columns are defined in the raw data configuration.$",
        ):
            header_reader.read_and_validate_column_headers(file_path)

    def test_custom_separator(self) -> None:
        file_tag = "tagPipeSeparatedNonUTF8"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag, suffix=".txt")

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        result = header_reader.read_and_validate_column_headers(file_path)
        self.assertEqual(result, ["PRIMARY_COL1", "COL2", "COL3", "COL4"])

    def test_infer_columns_from_config(self) -> None:
        file_tag = "tagFileConfigHeaders"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        result = header_reader.read_and_validate_column_headers(file_path)
        self.assertEqual(result, ["COL1", "COL2", "COL3"])

    def test_missing_column_in_file(self) -> None:
        file_tag = "tagColumnMissingInRawData"
        file_config = self.region_raw_file_config.raw_file_configs[file_tag]
        file_path = self._get_and_register_csv_gcs_path(file_tag)

        header_reader = DirectIngestRawFileHeaderReader(self.fs, file_config)

        with self.assertRaises(ValueError) as context:
            header_reader.read_and_validate_column_headers(file_path)

        expected_msg = (
            "Columns [COL2] found in config for [tagColumnMissingInRawData] were not found in the raw data file.",
        )
        self.assertEqual(expected_msg, context.exception.args)

    def _get_and_register_csv_gcs_path(
        self,
        file_tag: str,
        suffix: str = ".csv",
    ) -> GcsfsFilePath:
        local_path = os.path.join(
            os.path.relpath(
                os.path.dirname(direct_ingest_fixtures.__file__),
            ),
            self.state_code + "/" + file_tag + suffix,
        )
        gcs_path = GcsfsFilePath.from_absolute_path(local_path)

        self.fs.test_add_path(gcs_path, local_path)

        return gcs_path

    def _register_csv_contents(self, file_tag: str, contents: str) -> GcsfsFilePath:
        gcs_path = GcsfsFilePath.from_absolute_path(
            f"gs://test-bucket/{self.state_code}/{file_tag}.csv"
        )
        self.fs.upload_from_string(gcs_path, contents, content_type="text/csv")
        return gcs_path


class ReadCsvFirstRowCustomTerminatorTest(unittest.TestCase):
    """Tests for reading a custom-line-terminated first row, focused on the
    MAX_CUSTOM_LINE_TERMINATOR_SCAN_SIZE cap."""

    DELIMITER = "†"
    TERMINATOR = "‡"

    def test_first_row_with_long_free_text_field_parses(self) -> None:
        """A first record whose free-text field pushes it past the legacy 10 KiB
        scan cap (but under the current cap) parses successfully. This is the case
        that broke US_CO eomis_hsencounter, whose first record was ~10.9 KiB of
        narrative clinical notes."""
        long_note = "a" * (50 * 1024)
        first_record = self.DELIMITER.join(["OFFENDER1", long_note, "2025/01/01"])
        trailing_record = self.DELIMITER.join(["OFFENDER2", "short", "2025/01/02"])
        contents = f"{first_record}{self.TERMINATOR}{trailing_record}{self.TERMINATOR}"

        result = read_csv_first_row(
            f=io.StringIO(contents),
            delimiter=self.DELIMITER,
            custom_line_terminator=self.TERMINATOR,
            ignore_quotes=True,
        )

        self.assertEqual(result, ["OFFENDER1", long_note, "2025/01/01"])

    def test_missing_terminator_beyond_cap_raises(self) -> None:
        """A file with no terminator within the cap fails loudly, so the cap still
        guards against buffering an entire mis-delimited file."""
        no_terminator = "x" * (MAX_CUSTOM_LINE_TERMINATOR_SCAN_SIZE + 10)

        with self.assertRaisesRegex(
            ValueError,
            r"Could not find a line terminator after reading "
            rf"\[{MAX_CUSTOM_LINE_TERMINATOR_SCAN_SIZE}\] or more characters",
        ):
            read_csv_first_row(
                f=io.StringIO(no_terminator),
                delimiter=self.DELIMITER,
                custom_line_terminator=self.TERMINATOR,
                ignore_quotes=True,
            )
