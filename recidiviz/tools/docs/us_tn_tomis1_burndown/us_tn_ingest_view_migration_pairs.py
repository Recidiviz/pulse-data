# Recidiviz - a data platform for criminal justice reform
# Copyright [C] 2026 Recidiviz, Inc.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# [at your option] any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
# =============================================================================
"""Manually-maintained pairing of US_TN ingest views [Tranche 1 of the TOMIS
1.0 -> TOMIS 2.0 migration, see TN-1939] from their legacy TOMIS 1.0 name to
their TOMIS 2.0 [MiCase] replacement, once one has been written.

This dict is NOT auto-populated. When a new US_TN ingest view is added, the
completeness check in
us_tn_ingest_view_migration_reporting.validate_ingest_view_migration_pairs
will fail until it is added here -- either as a new key [if it has no
replacement yet] or as the value of the existing key it replaces. The check
does not prescribe which; that judgment call belongs to whoever adds the view.
"""

# The entries below are scaffolded with a placeholder value
# of None -- add the 2.0 ingest view as they are written
US_TN_INGEST_VIEW_MIGRATION_PAIRS: dict[str, list[str] | None] = {
    "ProgramAssignment": None,
    "AssignedStaff": ["AssignedStaff_v2"],
    "AssignedStaffSupervisionPeriod_v2": ["AssignedStaffSupervisionPeriod_v3"],
    "CAFScoreAssessment": None,
    "DisciplinaryIncarcerationIncident": ["DisciplinaryIncarcerationIncident_v2"],
    "InferredViolations": ["InferredViolations_v2"],
    "OffenderMovementIncarcerationPeriod_v3": ["incarceration_periods"],
    "OffenderName": ["OffenderName_v2"],
    "RCAFandDCAFAssessments": ["RCAFandDCAFAssessments_v2"],
    "STGAssessment": ["STGAssessment_v2"],
    "Staff": ["Staff_v2"],
    "StaffCaseloadTypePeriod": ["StaffCaseloadTypePeriod_v2"],
    "StaffRoleLocationPeriods": ["StaffRolePeriods_v2", "StaffLocationPeriods_v2"],
    "StaffSupervisorPeriods": ["StaffSupervisorPeriods_v2"],
    "ViolationsAndSanctions": ["ViolationsAndSanctions_v2"],
    "VantagePointAssessments": ["VantagePointAssessments_tomis_2"],
    "diversion_sentence": ["diversion_sentence_v2"],
    "diversion_sentence_length": ["diversion_sentence_length_v2"],
    "drug_screen": ["drug_screen_v2"],
    "isc_sentence": ["isc_sentence_v2"],
    "isc_sentence_length": ["isc_sentence_length_v2"],
    "sentence_and_charge": ["sentence_and_charge_v2"],
    "sentence_length": ["sentence_length_v2"],
}
