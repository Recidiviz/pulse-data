# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2021 Recidiviz, Inc.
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
"""Custom enum parsers functions for US_TN. Can be referenced in an ingest view manifest
like this:

my_enum_field:
  $enum_mapping:
    $raw_text: MY_CSV_COL
    $custom_parser: us_tn_custom_enum_parsers.<function name>

Also holds other custom functions referenced via $custom, e.g.:

my_field:
  $custom:
    $function: us_tn_custom_enum_parsers.<function name>
    $args:
      some_arg: MY_CSV_COL
"""

from recidiviz.common.constants.state.state_assessment import StateAssessmentSubtype
from recidiviz.common.constants.state.state_program_assignment import (
    StateProgramAssignmentParticipationStatus,
)
from recidiviz.common.constants.state.state_staff_caseload_type import (
    StateStaffCaseloadType,
)
from recidiviz.common.constants.state.state_staff_role_period import (
    StateStaffRoleSubtype,
    StateStaffRoleType,
)
from recidiviz.common.constants.state.state_supervision_period import (
    StateSupervisionPeriodSupervisionType,
)

# What a $concat with $include_nulls writes into raw text for a missing value.
_NULL_RAW_TEXT_VALUE = "NONE"

# Prefixes of the MiCase OMS_CS_SENTENCE_TYPE codes for probation (PROB_FEL,
# PROB_MISD) and parole (PAROLE_DISC, PAROLE_IC) sentences.
_PROBATION_CASE_TYPE_PREFIX = "PROB_"
_PAROLE_CASE_TYPE_PREFIX = "PAROLE_"


def supervision_type_from_fields(
    raw_text: str,
) -> StateSupervisionPeriodSupervisionType:
    """Parse supervision type based on ranking of supervision level, supervision type and assignment type"""
    sup_level, assign_type, sup_type = raw_text.split("-")
    if sup_level == "9DP":
        return StateSupervisionPeriodSupervisionType.DEPORTED
    if sup_level in ("9AB", "NIA", "ZAB", "ZAC", "ZAP") or sup_type == "ABS":
        return StateSupervisionPeriodSupervisionType.ABSCONSION
    if sup_level in ("9WR", "WRT", "ZWS"):
        return StateSupervisionPeriodSupervisionType.WARRANT_STATUS
    if sup_level not in ("9AB", "ZAB", "ZAC", "ZAP", "9WR", "NIA", "WRT", "ZWS") and (
        sup_type in ("UNP", "DET", "SAI", "DIV", "INA", "MIS", "INT", "PPO")
        or (sup_type in ("COM", "ISC") and assign_type == "PRO")
    ):
        return StateSupervisionPeriodSupervisionType.PROBATION
    if sup_level not in ("9AB", "ZAB", "ZAC", "ZAP", "9WR", "NIA", "WRT", "ZWS",) and (
        sup_type in ("MAN", "TNP")
        or (sup_type in ("COM", "ISC") and assign_type == "PAO")
    ):
        return StateSupervisionPeriodSupervisionType.PAROLE
    if sup_level not in (
        "9AB",
        "ZAB",
        "ZAC",
        "ZAP",
        "9WR",
        "NIA",
        "WRB",
        "WRT",
        "ZWS",
    ) and (sup_type == "CCO" or (sup_type in ("COM", "ISC") and assign_type == "CCC")):
        return StateSupervisionPeriodSupervisionType.COMMUNITY_CONFINEMENT
    return StateSupervisionPeriodSupervisionType.INTERNAL_UNKNOWN


def supervision_type_from_fields_v3(
    raw_text: str,
) -> StateSupervisionPeriodSupervisionType:
    """Parse supervision type based on the same ranking supervision_type_from_fields
    uses for the TOMIS 1.0 source, adapted for the MiCase-sourced
    AssignedStaffSupervisionPeriod_v3 view: sup_level is the resolved
    SupervisionLevel description text (not a short TOMIS code), and there is
    no AssignmentType-equivalent column to disambiguate an ambiguous sup_type,
    so sup_type is used as-is once the sup_level overrides below don't apply.
    The raw text reads "<level>|<release type>|<case type>". When the episode
    has no release type, a probation or parole case type (PROB_FEL, PAROLE_DISC)
    sets the supervision type instead.
    """
    level_and_type, case_type = raw_text.rsplit("|", 1)
    sup_level, sup_type = level_and_type.split("|", 1)
    if sup_level == "Deported":
        return StateSupervisionPeriodSupervisionType.DEPORTED
    if sup_level in (
        "Absconder",
        "ABSCONDER PROBATION (Legacy TOMIS 1)",
        "ABSCONDER PAROLE (Legacy TOMIS 1)",
        "ABSCONDER COMM. CORR. (Legacy TOMIS 1)",
        "Not In Arrest",
    ):
        return StateSupervisionPeriodSupervisionType.ABSCONSION
    if sup_level in (
        "Warrant",
        "WARRANT STATUS OFFENDER (Legacy TOMIS 1)",
        "WARRANT STATUS (Legacy TOMIS 1)",
    ):
        return StateSupervisionPeriodSupervisionType.WARRANT_STATUS
    if not sup_type:
        return StateSupervisionPeriodSupervisionType.EXTERNAL_UNKNOWN
    if sup_type == "Probation":
        return StateSupervisionPeriodSupervisionType.PROBATION
    if sup_type == "Parole":
        return StateSupervisionPeriodSupervisionType.PAROLE
    if sup_type == "COMMUNITY_CONFINEMENT_CC_PLACEHOLDER":
        return StateSupervisionPeriodSupervisionType.COMMUNITY_CONFINEMENT
    if sup_type == _NULL_RAW_TEXT_VALUE and case_type.startswith(
        _PROBATION_CASE_TYPE_PREFIX
    ):
        return StateSupervisionPeriodSupervisionType.PROBATION
    if sup_type == _NULL_RAW_TEXT_VALUE and case_type.startswith(
        _PAROLE_CASE_TYPE_PREFIX
    ):
        return StateSupervisionPeriodSupervisionType.PAROLE
    return StateSupervisionPeriodSupervisionType.INTERNAL_UNKNOWN


def staff_role_type_from_staff_title(
    raw_text: str,
) -> StateStaffRoleType:
    if raw_text in ("PRBM", "PRBO", "PRBP", "PARO", "PAOS"):
        return StateStaffRoleType.SUPERVISION_OFFICER

    return StateStaffRoleType.INTERNAL_UNKNOWN


def staff_role_subtype_from_staff_title(
    raw_text: str,
) -> StateStaffRoleSubtype:
    if raw_text in (
        "PAOS",
        "PRBM",
    ):  # parole supervisor and probation manager, both supervisor officers
        return StateStaffRoleSubtype.SUPERVISION_OFFICER_SUPERVISOR

    if raw_text in ("PRBO", "PRBP", "PARO"):
        return StateStaffRoleSubtype.SUPERVISION_OFFICER

    return StateStaffRoleSubtype.INTERNAL_UNKNOWN


def staff_role_type_from_job_classification(
    raw_text: str,
) -> StateStaffRoleType:
    if raw_text in (
        "PROBATION/PAROLE OFFICER",
        "PROBATION OFFICER",
        "PAROLE OFFICER",
        "PROBATION MANAGER",
        "PAROLE OFFICER SUPERVISOR",
    ):
        return StateStaffRoleType.SUPERVISION_OFFICER

    return StateStaffRoleType.INTERNAL_UNKNOWN


def staff_role_subtype_from_job_classification(
    raw_text: str,
) -> StateStaffRoleSubtype:
    if raw_text in ("PROBATION MANAGER", "PAROLE OFFICER SUPERVISOR"):
        return StateStaffRoleSubtype.SUPERVISION_OFFICER_SUPERVISOR

    if raw_text in ("PROBATION/PAROLE OFFICER", "PROBATION OFFICER", "PAROLE OFFICER"):
        return StateStaffRoleSubtype.SUPERVISION_OFFICER

    return StateStaffRoleSubtype.INTERNAL_UNKNOWN


def program_participation_status(
    raw_text: str,
) -> StateProgramAssignmentParticipationStatus:
    """
    DISCHARGED_SUCCCESSFUL: CMP - Completed, SUC - Successful Completion, GED - GED Earned
    DISCHARGED_UNSUCCESSFUL: PCD - Poor Conduct, UNC - Unsuccessful Completion, RLD - Released
    DISCHARGED_OTHER: TRH - (Transfer, Revocation Hearing), DSP - Recommended on LIBK/LIBL,
                    TRN - Transferred, HLT - HEALTH, STR - START TAP RECOMMENDED PROGRAM,
                    CLC - CUSTODY LEVEL CHANGE
    DECEASED: DCD - Deceased
    REFUSED: STM - Self Termination
    """
    discharged_successful = {"CMP", "SUC", "GED"}
    discharged_unsuccessful = {"PCD", "UNC", "RLD"}
    discharged_other = {"TRH", "DSP", "TRN", "HLT", "STR", "CLC"}
    deceased = {"DCD"}
    refused = {"STM"}
    (
        start_date,
        end_date,
        recommendation_date,
        treatment_terminated_reason,
    ) = raw_text.split("@@")
    if start_date != "NONE" and end_date == "NONE":
        return StateProgramAssignmentParticipationStatus.IN_PROGRESS
    if start_date == "NONE" and end_date == "NONE" and recommendation_date != "NONE":
        return StateProgramAssignmentParticipationStatus.PENDING
    if start_date == "NONE" and end_date == "NONE" and recommendation_date == "NONE":
        return StateProgramAssignmentParticipationStatus.PRESENT_WITHOUT_INFO
    if treatment_terminated_reason in discharged_successful:
        return StateProgramAssignmentParticipationStatus.DISCHARGED_SUCCESSFUL
    if treatment_terminated_reason in discharged_unsuccessful:
        return StateProgramAssignmentParticipationStatus.DISCHARGED_UNSUCCESSFUL
    if treatment_terminated_reason in discharged_other:
        return StateProgramAssignmentParticipationStatus.DISCHARGED_OTHER
    if treatment_terminated_reason in deceased:
        return StateProgramAssignmentParticipationStatus.DECEASED
    if treatment_terminated_reason in refused:
        return StateProgramAssignmentParticipationStatus.REFUSED
    return StateProgramAssignmentParticipationStatus.INTERNAL_UNKNOWN


def parse_staff_caseload_type(
    raw_text: str,
) -> StateStaffCaseloadType:
    """Assign staff caseload type based on raw text strings"""
    # putting this first because if it comes after all SCU Admin cases would be assigned to Sex Offense caseload
    if any(keyword in raw_text for keyword in ["ADMIN", "ABSCONDER"]):
        return StateStaffCaseloadType.TRANSITIONAL
    ##  this is second because we want to ensure sex offense caseloads will be viewed seperately
    if any(keyword in raw_text for keyword in ["SEX", "SCU"]):
        return StateStaffCaseloadType.SEX_OFFENSE
    if any(keyword in raw_text for keyword in ["ROCS", "RECOVERY COURT"]):
        return StateStaffCaseloadType.DRUG_COURT
    if any(keyword in raw_text for keyword in ["REHAB", "DRUG", "RECOVERY", "DRC"]):
        return StateStaffCaseloadType.ALCOHOL_AND_DRUG
    if "COURT" in raw_text:
        return StateStaffCaseloadType.OTHER_COURT
    if (
        any(keyword in raw_text for keyword in ["COMPLIANT", "TELEPHONE"])
        or raw_text == "IOT"
    ):
        return StateStaffCaseloadType.ADMINISTRATIVE_SUPERVISION
    if any(
        keyword in raw_text
        for keyword in [
            "PPO",
            "PROB",
            "PAROLE",
            "REG",
            "INTAKE",  # short term caseload
            "PA",
            "CC2",  # correctional counselor 2
            "CCII",  # correctional counselor 2
            "PRO",
            "GENERAL",
            "MANAGER",  # mapping this here for now since sometimes managers have caseloads
            "PPM",  # Probation/Parole Manager - not typically caseload carrier but sometimes take them on
            "ICOT",  # compact cases managed same as other general cases
            "ISC",
            "INTRA-STATE",
        ]
    ):
        return StateStaffCaseloadType.GENERAL

    return StateStaffCaseloadType.INTERNAL_UNKNOWN


def assessment_subtype_from_classification_type(
    raw_text: str,
) -> StateAssessmentSubtype:
    """Parses the subtype of a 2026 Classification policy form from raw text of the
    form "<ClassificationType>-<ClassificationFormType>", e.g. "RCAF_V2-ANNUAL", or just
    "<ClassificationType>" when the form type is blank. The ClassificationType alone
    decides the subtype, since DCAF is only used for initial classifications and RCAF
    only for reclassifications. A handful of DCAFs carry a ClassificationFormType of
    ANNUAL, which this treats as initial."""
    classification_type = raw_text.split("-", maxsplit=1)[0]
    if classification_type == "DCAF":
        return StateAssessmentSubtype.INITIAL
    if classification_type in ("RCAF", "RCAF_V2"):
        return StateAssessmentSubtype.REASSESSMENT
    raise ValueError(
        f"Unexpected ClassificationType [{classification_type}] in raw text "
        f"[{raw_text}]"
    )
