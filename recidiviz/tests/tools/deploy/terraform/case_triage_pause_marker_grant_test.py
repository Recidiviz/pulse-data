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
"""Checks that Case Triage's pause-marker grant in cloud-run.tf names the object
the US_CO contact note kill switch writes.

The grant's IAM condition hardcodes the marker's object name. If it drifts from
pause_marker_path, Case Triage loses permission to pause the flow and keeps
retrying a refused eOMIS login, which can lock out the account.
"""
import os
import unittest

import recidiviz.tools.deploy as deploy_pkg
from recidiviz.eomis.kill_switch import pause_marker_path
from recidiviz.eomis.us_co.constants import CO_CONTACT_NOTE_FLOW_KEY

_CLOUD_RUN_TF_PATH = os.path.join(
    os.path.dirname(deploy_pkg.__file__), "terraform", "cloud-run.tf"
)


class CaseTriagePauseMarkerGrantTest(unittest.TestCase):
    """Checks the Case Triage pause-marker grant against the kill switch path."""

    def test_pause_marker_grant_matches_kill_switch_path(self) -> None:
        marker_blob_name = pause_marker_path(
            project_id="recidiviz-staging", flow_name=CO_CONTACT_NOTE_FLOW_KEY
        ).blob_name
        # The trailing escaped quote closes the condition's string literal, so a
        # longer object name that merely starts with the marker's name fails.
        expected = f'/objects/{marker_blob_name}\\"'

        with open(_CLOUD_RUN_TF_PATH, encoding="utf-8") as tf_file:
            tf_contents = tf_file.read()

        self.assertIn(expected, tf_contents)
