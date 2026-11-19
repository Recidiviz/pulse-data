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
"""Helpers for the US_IX Moves Management tool: which MOVE_TO task eligibility
spans view belongs to each Placement Matrix facility, and how to find residents
housed in a Reception and Diagnostic Unit (RDU)."""

from typing import Iterable

from recidiviz.task_eligibility.eligibility_spans.us_ix import (
    move_to_icio,
    move_to_iscc,
    move_to_isci,
    move_to_mvtc,
    move_to_nici,
)
from recidiviz.task_eligibility.single_task_eligibility_spans_view_builder import (
    SingleTaskEligibilitySpansBigQueryViewBuilder,
)
from recidiviz.task_eligibility.utils.us_ix.us_ix_facility_query_fragments import (
    UsIxPlacementMatrixFacility,
)

# TODO(ID-645): Derive this mapping automatically in the next iteration of the
# Moves Management infrastructure instead of maintaining it by hand.
US_IX_MOVE_TO_TES_VIEW_BUILDERS_BY_FACILITY: dict[
    UsIxPlacementMatrixFacility, SingleTaskEligibilitySpansBigQueryViewBuilder
] = {
    UsIxPlacementMatrixFacility.ICIO: move_to_icio.VIEW_BUILDER,
    UsIxPlacementMatrixFacility.ISCC: move_to_iscc.VIEW_BUILDER,
    UsIxPlacementMatrixFacility.ISCI: move_to_isci.VIEW_BUILDER,
    UsIxPlacementMatrixFacility.MVTC: move_to_mvtc.VIEW_BUILDER,
    UsIxPlacementMatrixFacility.NICI: move_to_nici.VIEW_BUILDER,
}


def us_ix_in_reception_unit_clause(
    facilities: Iterable[UsIxPlacementMatrixFacility],
) -> str:
    """Returns a SQL condition on the facility and housing_unit columns of
    housing_unit_sessions that is true when the housing unit is the Reception and
    Diagnostic Unit (RDU) of one of the facilities, such as ISCI's UNIT 15- units.
    Facilities with no RDU are skipped."""
    return " OR ".join(
        f"(facility = '{facility.value}' AND STARTS_WITH(housing_unit, '{prefix}'))"
        for facility in facilities
        if (prefix := facility.reception_housing_unit_prefix) is not None
    )
