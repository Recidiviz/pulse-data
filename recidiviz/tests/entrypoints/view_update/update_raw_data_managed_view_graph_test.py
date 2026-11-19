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
"""Tests for update_raw_data_managed_view_graph.py"""

import os
import unittest
from unittest.mock import patch

from recidiviz.entrypoints.view_update.update_raw_data_managed_view_graph import (
    UpdateRawDataManagedViewGraphEntrypoint,
)
from recidiviz.utils.airflow_dag import AirflowDag
from recidiviz.utils.environment import DAG_ID
from recidiviz.utils.metadata import local_project_id_override

_PROJECT_ID = "recidiviz-456"


class TestUpdateRawDataManagedViewGraphEntrypoint(unittest.TestCase):
    """Tests for UpdateRawDataManagedViewGraphEntrypoint."""

    def setUp(self) -> None:
        self.dag_id_patcher = patch.dict(
            os.environ, {DAG_ID: AirflowDag.RAW_DATA_IMPORT.dag_id(_PROJECT_ID)}
        )
        self.dag_id_patcher.start()

        self.execute_patcher = patch(
            "recidiviz.entrypoints.view_update.update_raw_data_managed_view_graph"
            ".execute_view_graph_update"
        )
        self.mock_execute = self.execute_patcher.start()

        self.graph_patcher = patch(
            "recidiviz.entrypoints.view_update.update_raw_data_managed_view_graph"
            ".raw_data_view_graph_for_state"
        )
        self.mock_graph_fn = self.graph_patcher.start()

    def tearDown(self) -> None:
        self.dag_id_patcher.stop()
        self.execute_patcher.stop()
        self.graph_patcher.stop()

    def _run_entrypoint(self, state_code: str) -> None:
        """Runs the entrypoint as the entrypoint executor would, parsing the given
        state code through the entrypoint's own parser."""
        args = UpdateRawDataManagedViewGraphEntrypoint.get_parser().parse_args(
            [f"--state_code={state_code}"]
        )
        with local_project_id_override(_PROJECT_ID):
            UpdateRawDataManagedViewGraphEntrypoint.run_entrypoint(args=args)

    def test_state_with_raw_data_graph_executes(self) -> None:
        self._run_entrypoint("US_XX")
        self.mock_execute.assert_called_once_with(self.mock_graph_fn.return_value)

    def test_state_without_raw_data_graph_skips(self) -> None:
        self.mock_graph_fn.return_value = None
        self._run_entrypoint("US_XX")
        self.mock_execute.assert_not_called()

    def test_graph_owned_by_other_dag_raises(self) -> None:
        with patch.dict(
            os.environ, {DAG_ID: AirflowDag.CALCULATION.dag_id(_PROJECT_ID)}
        ):
            with self.assertRaisesRegex(
                ValueError,
                r"^Raw data view graphs read source tables in update group "
                r"\[RAW_DATA_IMPORT\], but DAG \[recidiviz-456_calculation_dag\] owns "
                r"update group \[CALC\]\.",
            ):
                self._run_entrypoint("US_XX")
        self.mock_execute.assert_not_called()

    def test_outside_airflow_pod_raises(self) -> None:
        with patch.dict(os.environ, clear=True):
            with self.assertRaisesRegex(
                RuntimeError, r"^This entrypoint must be run from within"
            ):
                self._run_entrypoint("US_XX")
        self.mock_execute.assert_not_called()
