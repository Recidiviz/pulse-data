# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2019 Recidiviz, Inc.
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
"""Shared util functions dealing with direct ingest of regions."""

import os
from typing import List, Set

from recidiviz.common.constants.states import StateCode
from recidiviz.common.constants.tenants import Tenant
from recidiviz.common.file_system import is_non_empty_code_directory
from recidiviz.ingest.direct import direct_ingest_regions, regions
from recidiviz.ingest.direct.types.ingest_pipeline_type import IngestPipelineType

_REGIONS_DIR = os.path.dirname(regions.__file__)


def get_existing_region_dir_paths() -> List[str]:
    """Returns list of paths to all region directories in ingest/direct/regions."""
    return [os.path.join(_REGIONS_DIR, d) for d in get_existing_region_codes()]


def get_existing_region_codes() -> Set[str]:
    """Returns a set of region codes that have a corresponding region directory in
    ingest/direct/regions.
    """
    return {
        d
        for d in os.listdir(_REGIONS_DIR)
        if is_non_empty_code_directory(os.path.join(_REGIONS_DIR, d))
        and not d.startswith("__")
    }


def get_existing_direct_ingest_states() -> List[StateCode]:
    """Returns an alphabetically sorted list of state codes that have a corresponding
    region directory in ingest/direct/regions.
    """
    return [
        StateCode(region_code.upper())
        for region_code in sorted(get_existing_region_codes())
        if StateCode.is_state_code(region_code)
    ]


def get_existing_direct_ingest_tenants() -> List[Tenant]:
    """Returns the Tenant for each state code that has a corresponding region
    directory in ingest/direct/regions, for code that treats those regions as data
    namespaces rather than as US states.
    """
    return [
        Tenant.from_state_code(state_code)
        for state_code in get_existing_direct_ingest_states()
    ]


def get_direct_ingest_states_existing_in_env() -> List[StateCode]:
    """Returns list of states that have existing direct ingest infrastructure in the
    environment.
    """
    return [
        state_code
        for state_code in get_existing_direct_ingest_states()
        if direct_ingest_regions.get_direct_ingest_region(
            state_code.value.lower()
        ).exists_in_env()
    ]


def get_direct_ingest_tenants_existing_in_env() -> List[Tenant]:
    """Returns the Tenant for each state that has existing direct ingest
    infrastructure in the environment, for code that treats those regions as data
    namespaces rather than as US states.
    """
    return [
        Tenant.from_state_code(state_code)
        for state_code in get_direct_ingest_states_existing_in_env()
    ]


def get_direct_ingest_states_existing_in_project(project_id: str) -> List[StateCode]:
    """Returns list of states that have existing direct ingest infrastructure in the
    given project.
    """
    return [
        state_code
        for state_code in get_existing_direct_ingest_states()
        if direct_ingest_regions.get_direct_ingest_region(
            state_code.value.lower()
        ).exists_in_project(project_id=project_id)
    ]


def get_direct_ingest_states_launched_in_env() -> List[StateCode]:
    """Returns list of states that have direct ingest launched in the environment."""
    return [
        state_code
        for state_code in get_existing_direct_ingest_states()
        if direct_ingest_regions.get_direct_ingest_region(
            state_code.value.lower()
        ).is_ingest_launched_in_env()
    ]


def get_direct_ingest_tenants_launched_in_env() -> List[Tenant]:
    """Returns the Tenant for each state that has direct ingest launched in the
    environment, for code that treats the launched regions as data namespaces
    rather than as US states.
    """
    return [
        Tenant.from_state_code(state_code)
        for state_code in get_direct_ingest_states_launched_in_env()
    ]


def get_direct_ingest_states_with_launchable_ingest_views_in_project(
    *, pipeline_type: IngestPipelineType, project_id: str
) -> List[StateCode]:
    """Returns list of states with launchable ingest views for the given pipeline type
    in the given project, i.e. states whose pipeline of that type actually runs there.
    """
    return [
        state_code
        for state_code in get_existing_direct_ingest_states()
        if direct_ingest_regions.get_direct_ingest_region(
            state_code.value.lower()
        ).has_launchable_ingest_views_for_pipeline(
            pipeline_type=pipeline_type, project_id=project_id
        )
    ]
