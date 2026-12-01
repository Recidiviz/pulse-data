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
"""Helpers for getting information about all Airflow DAGs that are deployed in a
project.
"""

from typing import List, Set

from recidiviz.airflow.dags.utils.config_utils import (
    DOCUMENT_COLLECTION_NAME_FILTER,
    INGEST_INSTANCE,
    STATE_CODE_FILTER,
    TENANT_FILTER,
)
from recidiviz.utils.airflow_dag import AirflowDag

INITIALIZE_DAG_GROUP_ID = "initialize_dag"


def get_metadata_maintenance_dag_id(project_id: str) -> str:
    """Returns the id of the calculation DAG defined in metadata_maintenance_dag.py."""
    return AirflowDag.METADATA_MAINTENANCE.dag_id(project_id)


def get_calculation_dag_id(project_id: str) -> str:
    """Returns the id of the calculation DAG defined in calculation_dag.py."""
    return AirflowDag.CALCULATION.dag_id(project_id)


def get_monitoring_dag_id(project_id: str) -> str:
    """Returns the id of the monitoring DAG defined in monitoring_dag.py."""
    return AirflowDag.MONITORING.dag_id(project_id)


def get_raw_data_import_dag_id(project_id: str) -> str:
    """Returns the id of the raw data import DAG defined in raw_data_import_dag.py."""
    return AirflowDag.RAW_DATA_IMPORT.dag_id(project_id)


def get_llm_document_extraction_dag_id(project_id: str) -> str:
    """Returns the id of the LLM document extraction DAG defined in llm_document_extraction_dag.py."""
    return AirflowDag.LLM_DOCUMENT_EXTRACTION.dag_id(project_id)


def get_identity_ingest_dag_id(project_id: str) -> str:
    """Returns the id of the identity ingest DAG defined in identity_ingest_dag.py."""
    return AirflowDag.IDENTITY_INGEST.dag_id(project_id)


def get_sftp_dag_id(project: str) -> str:
    """Returns the id of the monitoring DAG defined in sftp_dag.py."""
    return AirflowDag.SFTP.dag_id(project)


def get_all_dag_ids(project_id: str) -> List[str]:
    """A list of all DAGs that are deployed in the given project. Each should have a
    corresponding DAG definition in a recidiviz/airflow/dags/*_dag.py file.
    """
    return [dag_id.dag_id(project_id) for dag_id in AirflowDag]


def get_known_configuration_parameters(project_id: str, dag_id: str) -> Set[str]:
    """Returns the set of parameters that are valid for the DAG with the given name.

    NOTE: If a new parameter is being added, add it here and review the values returned
    for the given DAG in get_discrete_configuration_parameters() list.
    """
    if dag_id == get_calculation_dag_id(project_id):
        return set()
    if dag_id == get_monitoring_dag_id(project_id):
        return set()
    if dag_id == get_sftp_dag_id(project_id):
        return set()
    if dag_id == get_raw_data_import_dag_id(project_id):
        # TODO(OBT-57474): Remove STATE_CODE_FILTER once no caller sends it.
        return {
            INGEST_INSTANCE,
            TENANT_FILTER,
            STATE_CODE_FILTER,
        }
    if dag_id == get_metadata_maintenance_dag_id(project_id):
        return set()
    if dag_id == get_llm_document_extraction_dag_id(project_id):
        return {STATE_CODE_FILTER, DOCUMENT_COLLECTION_NAME_FILTER}
    if dag_id == get_identity_ingest_dag_id(project_id):
        return {TENANT_FILTER}
    raise ValueError(f"Unexpected dag_id [{dag_id}]")


def get_discrete_configuration_parameters(project_id: str, dag_id: str) -> List[str]:
    """Returns a list of parameters that cause DAG Run history to partition into
    discrete sets of runs for the purpose of tracking incident resolution.

    For example, we track incidents for primary instance runs and secondary instance
    runs separately.
    """
    if dag_id == get_calculation_dag_id(project_id):
        return []
    if dag_id == get_monitoring_dag_id(project_id):
        return []
    if dag_id == get_sftp_dag_id(project_id):
        return []
    if dag_id == get_raw_data_import_dag_id(project_id):
        return [INGEST_INSTANCE]
    if dag_id == get_metadata_maintenance_dag_id(project_id):
        return []
    if dag_id == get_llm_document_extraction_dag_id(project_id):
        return []
    if dag_id == get_identity_ingest_dag_id(project_id):
        return []
    raise ValueError(f"Unexpected dag_id [{dag_id}]")
