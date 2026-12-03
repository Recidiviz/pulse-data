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
"""Tests for us_az_ucci_assessments_export."""
import datetime
import unittest

from recidiviz.cloud_storage.gcsfs_path import GcsfsBucketPath, GcsfsFilePath
from recidiviz.entrypoints.ingest.us_az_ucci_assessments_export import (
    upload_rows_to_gcs,
)
from recidiviz.ingest.direct.raw_data.raw_file_configs import (
    DirectIngestRegionRawFileConfig,
)
from recidiviz.tests.cloud_storage.fake_gcs_file_system import FakeGCSFileSystem
from recidiviz.tests.ingest.direct import fake_regions


class UploadRowsToGcsTest(unittest.TestCase):
    """Tests for upload_rows_to_gcs."""

    def test_writes_rows_in_raw_file_config_format(self) -> None:
        fs = FakeGCSFileSystem()
        # This config's file is ISO-8859-1 encoded, ignores quotes, and ends each
        # line with "@".
        raw_file_config = DirectIngestRegionRawFileConfig(
            region_code="us_xx", region_module=fake_regions
        ).raw_file_configs["tagCustomLineTerminatorNonUTF8"]

        destination_path = upload_rows_to_gcs(
            fs=fs,
            rows=[
                {"PRIMARY_COL1": "101", "COL2": "Café", "COL3": "", "COL4": "x"},
                {"PRIMARY_COL1": "102", "COL2": "Low", "COL3": "y", "COL4": ""},
            ],
            raw_file_config=raw_file_config,
            destination_bucket=GcsfsBucketPath("test-raw-files"),
            update_datetime=datetime.datetime(
                2026, 11, 18, 3, 0, 0, tzinfo=datetime.UTC
            ),
        )

        self.assertEqual(
            GcsfsFilePath(
                bucket_name="test-raw-files",
                blob_name="unprocessed_2026-11-18T03:00:00:000000_raw_tagCustomLineTerminatorNonUTF8.csv",
            ),
            destination_path,
        )
        self.assertEqual(
            b"PRIMARY_COL1,COL2,COL3,COL4@101,Caf\xe9,,x@102,Low,y,@",
            fs.download_as_bytes(destination_path),
        )
