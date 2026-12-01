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
"""Logic for raw-data-import-specfic branching"""
from itertools import product
from typing import Callable, Dict, List, Optional, Union

from airflow.models import DagRun

from recidiviz.airflow.dags.utils.branching_by_key import DAGNode
from recidiviz.airflow.dags.utils.config_utils import (
    get_ingest_instance,
    get_tenant_filter_with_state_code_fallback,
)
from recidiviz.common.constants.tenants import Tenant
from recidiviz.ingest.direct.regions.direct_ingest_region_utils import (
    get_direct_ingest_tenants_launched_in_env,
)
from recidiviz.ingest.direct.types.direct_ingest_instance import DirectIngestInstance


def get_raw_data_import_branch_key(
    tenant: Tenant, ingest_instance: DirectIngestInstance
) -> str:
    """Given a |tenant| and |ingest_instance|, returns the name of the branch that
    will execute the raw data import.
    """
    return f"{tenant.value.lower()}_{ingest_instance.value.lower()}_import_branch"


def get_raw_data_branch_filter(dag_run: DagRun) -> Optional[List[str]]:
    """Returns the branch key associated with the parameters passed to |dag_run|;
    otherwise, returns None if no parameters are provided.
    """
    selected_tenant_str = get_tenant_filter_with_state_code_fallback(dag_run)
    selected_tenant = (
        Tenant(selected_tenant_str.upper()) if selected_tenant_str else None
    )
    selected_raw_data_instance_str = get_ingest_instance(dag_run)
    selected_raw_data_instance = (
        DirectIngestInstance(selected_raw_data_instance_str.upper())
        if selected_raw_data_instance_str
        else None
    )

    if selected_tenant and selected_raw_data_instance:
        return [
            get_raw_data_import_branch_key(selected_tenant, selected_raw_data_instance)
        ]
    if selected_raw_data_instance:
        return [
            get_raw_data_import_branch_key(tenant, selected_raw_data_instance)
            for tenant in get_direct_ingest_tenants_launched_in_env()
        ]

    if selected_tenant:
        raise ValueError("Cannot build branch filter with only a tenant")

    return None


def create_raw_data_branch_map(
    branched_task_function: Callable[
        [Tenant, DirectIngestInstance],
        Union[DAGNode, List[DAGNode]],
    ],
) -> Dict[str, Union[List[DAGNode], DAGNode]]:
    """Creates a branching operator for each tenant and raw_data_instance launched
    in the current environment
    """

    task_group_by_task_id: Dict[str, Union[DAGNode, List[DAGNode]]] = {}

    launched_tenant_and_ingest_pairs = product(
        get_direct_ingest_tenants_launched_in_env(), DirectIngestInstance
    )

    # sort by the branch key so DAG insertion order matches the alphabetical order of
    # the branch task ids in topological_sort (which determines ui visual sorting).
    # Sorting on tenant.value + instance.value instead would order a tenant value
    # that is a prefix of another wrong (e.g. US_NYC before US_NY), since the branch
    # key's separators flip the comparison.
    for (tenant, ingest_instance,) in sorted(
        launched_tenant_and_ingest_pairs,
        key=lambda x: get_raw_data_import_branch_key(x[0], x[1]),
    ):
        task_group_by_task_id[
            get_raw_data_import_branch_key(tenant, ingest_instance)
        ] = branched_task_function(tenant, ingest_instance)

    return task_group_by_task_id
