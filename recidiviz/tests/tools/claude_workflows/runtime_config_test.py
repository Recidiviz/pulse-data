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
"""Tests for pg_ticket_diagnosis/runtime_config.py."""
import os
import unittest
from unittest import mock

from recidiviz.common.constants.states import StateCode
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis import runtime_config
from recidiviz.tools.claude_workflows.pg_ticket_diagnosis.runtime_config import (
    RuntimeConfig,
    load_runtime_config,
)


class TestLoadRuntimeConfigStateCode(unittest.TestCase):
    """Tests how load_runtime_config reads the ticket's Region label state code.

    .github/workflows/pg-diagnosis.yml forwards it as STATE_CODE. It's optional:
    manual runs and tickets labeled for more than one state send nothing.
    """

    _BASE_ENV = {"GCP_PROJECT_ID": "recidiviz-staging", "BUILD_ID": "test-build"}

    def _config(self, state_code: str) -> RuntimeConfig:
        with mock.patch.dict(
            os.environ, {**self._BASE_ENV, "STATE_CODE": state_code}, clear=True
        ):
            return load_runtime_config()

    def test_parses_state_code(self) -> None:
        self.assertEqual(StateCode.US_TX, self._config("US_TX").labeled_state_code)

    def test_lowercase_state_code_is_normalized(self) -> None:
        self.assertEqual(StateCode.US_TX, self._config("us_tx").labeled_state_code)

    def test_absent_state_code_is_none(self) -> None:
        with mock.patch.dict(os.environ, self._BASE_ENV, clear=True):
            self.assertIsNone(load_runtime_config().labeled_state_code)

    def test_empty_state_code_is_none(self) -> None:
        self.assertIsNone(self._config("").labeled_state_code)

    def test_unparseable_state_code_degrades_to_none(self) -> None:
        # A mistyped label shouldn't kill a run that used to work.
        # assertLogs misses this when Alembic's fileConfig, run by migration tests
        # in the same worker, has already disabled the module logger.
        with mock.patch.object(runtime_config, "logger") as mock_logger:
            self.assertIsNone(self._config("US_PO").labeled_state_code)
        mock_logger.warning.assert_called_once_with(
            "Ignoring unparseable STATE_CODE=[%s]", "US_PO"
        )
