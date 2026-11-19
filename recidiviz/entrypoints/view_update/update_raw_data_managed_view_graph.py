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
"""Entrypoint for updating a single state's raw data view graph."""

import argparse
import logging

from recidiviz.common.constants.states import StateCode
from recidiviz.entrypoints.entrypoint_interface import EntrypointInterface
from recidiviz.ingest.direct.views.raw_data_view_graphs import (
    raw_data_view_graph_for_state,
)
from recidiviz.source_tables.source_table_config import SourceTableUpdateGroup
from recidiviz.source_tables.source_table_update_group_dag import (
    source_table_update_group_for_dag_id,
)
from recidiviz.utils import metadata
from recidiviz.utils.environment import (
    AirflowKubernetesPodEnvironment,
    NotInAirflowKubernetesPodError,
)
from recidiviz.view_registry.execute_view_graph_update import execute_view_graph_update


class UpdateRawDataManagedViewGraphEntrypoint(EntrypointInterface):
    """Entrypoint for updating a single state's raw data view graph."""

    @staticmethod
    def get_parser() -> argparse.ArgumentParser:
        """Parses arguments for the raw data view graph update process."""
        parser = argparse.ArgumentParser()
        parser.add_argument(
            "--state_code",
            help="The state whose raw data view graph to update",
            type=StateCode,
            choices=list(StateCode),
            required=True,
        )
        return parser

    @staticmethod
    def run_entrypoint(*, args: argparse.Namespace) -> None:
        state_code = args.state_code
        project_id = metadata.project_id()

        try:
            dag_id = AirflowKubernetesPodEnvironment.get_dag_id()
        except NotInAirflowKubernetesPodError as exc:
            raise RuntimeError(
                "This entrypoint must be run from within an Airflow DAG's "
                "KubernetesPodOperator."
            ) from exc

        dag_update_group = source_table_update_group_for_dag_id(
            dag_id, project_id=project_id
        )
        if dag_update_group is not SourceTableUpdateGroup.RAW_DATA_IMPORT:
            raise ValueError(
                f"Raw data view graphs read source tables in update group "
                f"[{SourceTableUpdateGroup.RAW_DATA_IMPORT.value}], but DAG [{dag_id}] "
                f"owns update group [{dag_update_group.value}]. Update raw data view "
                f"graphs from the raw data import DAG."
            )

        # a state with no documented raw data has no view graph to update.
        view_graph = raw_data_view_graph_for_state(state_code, project_id)
        if not view_graph:
            logging.info(
                "State [%s] has no raw data view graph in project [%s]; nothing to "
                "update.",
                state_code.value,
                project_id,
            )
            return

        execute_view_graph_update(view_graph)
