# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2024 Recidiviz, Inc.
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
This module aims to encapsulate common elements for all ingest testing.

It defines some core classes:
  - BaseStateIngestTestCase (has methods needed for testing views and mappings)
  - EnumManifestParsingTestCase (to test parsing Enums from raw data)
"""
import csv
import os
import re
import unittest
from collections.abc import Mapping

from recidiviz.common.constants.states import StateCode
from recidiviz.common.io.local_file_contents_handle import LocalFileContentsHandle
from recidiviz.ingest.direct.direct_ingest_regions import get_direct_ingest_region
from recidiviz.ingest.direct.ingest_mappings.activity_ingest_view_manifest_compiler_delegate import (
    ActivityIngestViewManifestCompilerDelegate,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_contents_context import (
    IngestViewContentsContext,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest import (
    EntityTreeManifest,
    EnumMappingManifest,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest_compiler import (
    IngestViewManifest,
    IngestViewManifestCompiler,
)
from recidiviz.tests.ingest.direct.fixture_util import (
    INGEST_MAPPING_OUTPUT_SUBDIR,
    enum_parsing_fixture_path,
)
from recidiviz.utils.environment import in_ci


def validate_view_launches_in_test_context(
    manifest: IngestViewManifest, context: IngestViewContentsContext
) -> None:
    """Raises a ValueError when the given view is turned off (via launch_env) in
    the environment the given test context simulates, naming how to fix the test.
    Mapping tests call this before parsing so the author sees this message instead
    of the parser's bare should_launch error.
    """
    if manifest.should_launch(context):
        return
    raise ValueError(
        f"Ingest view [{manifest.ingest_view_name}] is turned off (launch_env) in the "
        f"environment this test simulates, so this test cannot parse its mapping. If "
        f"the launch gate reads a feature flag, override feature_flag_overrides() on "
        f"this test class to pin each flag to the value under which the view launches."
    )


class BaseStateIngestTestCase(unittest.TestCase):
    """Holds methods and functionality needed by multiple types of ingest tests."""

    INGEST_TEST_NAME_REGEX = re.compile(r"^test_(\w+)__for__(\w+)$")

    @classmethod
    def state_code(cls) -> StateCode:
        raise NotImplementedError("Ingest tests must have a StateCode!")

    @classmethod
    def feature_flag_overrides(cls) -> Mapping[str, bool]:
        """Returns feature flag values to pin, keyed by bare flag name, when
        parsing mappings in this test. Defaults to no overrides, so each flag
        uses its real value for the staging project. Override in a subclass when
        a mapping's behavior is gated on a flag, so the test does not change
        behavior when the flag's real value flips.
        """
        return {}

    @classmethod
    def build_ingest_view_manifest_compiler(cls) -> IngestViewManifestCompiler:
        return IngestViewManifestCompiler(
            delegate=ActivityIngestViewManifestCompilerDelegate(
                region=get_direct_ingest_region(cls.state_code().value)
            )
        )

    def setUp(self) -> None:
        super().setUp()
        self.ingest_view_manifest_compiler = self.build_ingest_view_manifest_compiler()
        if not in_ci():
            self.maxDiff = None

    @classmethod
    def get_ingest_view_name_and_characteristic(
        cls, test_method_name: str
    ) -> tuple[str, str]:
        if not (matches := cls.INGEST_TEST_NAME_REGEX.match(test_method_name)):
            raise ValueError(
                f"Test method name did not match required format: {test_method_name}. "
                "Test names must be 'test_<ingest view name>__for__<thing you are testing>'"
            )
        ingest_view_name, characteristic = matches.groups()
        return str(ingest_view_name), str(characteristic)

    def create_directory_for_characteristic_level_fixtures(
        self, expected_fixture_path: str, characteristic: str
    ) -> None:
        """
        Creates the directory needed for fixture files named for a characteristic.
        These include:
            - ingest view results: The output of ingest view tests / input of ingest mapping tests
            - ingest mapping results: The output of ingest mapping tests
        """
        ext = "txt" if INGEST_MAPPING_OUTPUT_SUBDIR in expected_fixture_path else "csv"
        directory = expected_fixture_path.strip(f"{characteristic}.{ext}")
        os.makedirs(directory, exist_ok=True)


class EnumManifestParsingTestCase(BaseStateIngestTestCase):
    """This TestCase serves as the base for testing complex parsing of enums from raw text."""

    @classmethod
    def state_code(cls) -> StateCode:
        raise NotImplementedError("Ingest tests must have a StateCode!")

    def parse_manifest(self, ingest_view_name: str) -> EntityTreeManifest:
        manifest = self.ingest_view_manifest_compiler.compile_manifest(
            ingest_view_name=ingest_view_name
        )
        return manifest.output

    def run_enum_manifest_parsing_test(
        self, file_tag: str, enum_parser_manifest: EnumMappingManifest
    ) -> None:
        fixture_path = enum_parsing_fixture_path(self.state_code(), file_tag)
        contents_handle = LocalFileContentsHandle(fixture_path, cleanup_file=False)
        for row in csv.DictReader(contents_handle.get_contents_iterator()):
            _ = enum_parser_manifest.build_from_row(
                row,
                context=IngestViewContentsContext.build_for_tests(
                    state_code=self.state_code(),
                    feature_flag_overrides=self.feature_flag_overrides(),
                ),
            )
