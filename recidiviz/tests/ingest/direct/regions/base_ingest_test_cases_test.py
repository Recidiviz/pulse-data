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
"""Tests for the helpers in base_ingest_test_cases.py."""
import unittest

from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct.feature_flags_registry import resolve_ingest_feature_flags
from recidiviz.ingest.direct.ingest_mappings.activity_ingest_view_manifest_compiler_delegate import (
    ActivityIngestViewManifestCompilerDelegate,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_contents_context import (
    IngestViewContentsContext,
)
from recidiviz.ingest.direct.ingest_mappings.ingest_view_manifest_compiler import (
    IngestViewManifest,
    IngestViewManifestCompiler,
)
from recidiviz.tests.ingest.direct import fake_regions
from recidiviz.tests.ingest.direct.regions.base_ingest_test_cases import (
    validate_view_launches_in_test_context,
)
from recidiviz.tests.utils.fake_region import fake_region
from recidiviz.utils.environment import GCP_PROJECT_STAGING


class ValidateViewLaunchesInTestContextTest(unittest.TestCase):
    """Tests for validate_view_launches_in_test_context."""

    staging_manifest: IngestViewManifest

    @classmethod
    def setUpClass(cls) -> None:
        # The fake US_YY region's basic view is launch_env: $env: is_staging.
        region = fake_region(
            region_code="us_yy", environment="staging", region_module=fake_regions
        )
        compiler = IngestViewManifestCompiler(
            ActivityIngestViewManifestCompilerDelegate(region=region)
        )
        cls.staging_manifest = compiler.compile_manifest(ingest_view_name="basic")

    @staticmethod
    def _context(*, is_staging: bool) -> IngestViewContentsContext:
        return IngestViewContentsContext(
            is_local=False,
            is_staging=is_staging,
            is_production=not is_staging,
            is_sandbox=False,
            state_code=StateCode.US_YY,
            feature_flags=resolve_ingest_feature_flags(
                GCP_PROJECT_STAGING, Tenant.US_YY
            ),
        )

    def test_launchable_view_passes(self) -> None:
        validate_view_launches_in_test_context(
            self.staging_manifest, self._context(is_staging=True)
        )

    def test_turned_off_view_raises_with_fix(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Ingest view \[basic\] is turned off \(launch_env\) in the environment "
            r"this test simulates, so this test cannot parse its mapping\. If the "
            r"launch gate reads a feature flag, override feature_flag_overrides\(\) "
            r"on this test class to pin each flag to the value under which the "
            r"view launches\.$",
        ):
            validate_view_launches_in_test_context(
                self.staging_manifest, self._context(is_staging=False)
            )
