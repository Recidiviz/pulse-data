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
"""Custom enum parsers functions for US_AZ. Can be referenced in an ingest view manifest
like this:

my_enum_field:
  $enum_mapping:
    $raw_text: MY_CSV_COL
    $custom_parser: us_az_custom_enum_parsers.<function name>
"""
import re
from typing import Optional

from recidiviz.common.constants.state.state_incarceration_incident import (
    StateIncarcerationIncidentOutcomeType,
    StateIncarcerationIncidentType,
)
from recidiviz.common.constants.state.state_incarceration_period import (
    StateIncarcerationPeriodAdmissionReason,
    StateIncarcerationPeriodCustodyLevel,
    StateIncarcerationPeriodHousingUnitCategory,
    StateIncarcerationPeriodHousingUnitType,
)
from recidiviz.common.constants.state.state_person import StateEthnicity
from recidiviz.common.constants.state.state_program_assignment import (
    StateProgramAssignmentParticipationStatus,
)
from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.common.constants.state.state_staff_caseload_type import (
    StateStaffCaseloadType,
)
from recidiviz.common.constants.state.state_supervision_period import (
    StateSupervisionLevel,
)
from recidiviz.common.constants.state.state_supervision_violation import (
    StateSupervisionViolationType,
)
from recidiviz.common.constants.state.state_supervision_violation_response import (
    StateSupervisionViolationResponseDecision,
)
from recidiviz.ingest.direct.regions.us_az.ingest_views.common_sentencing_views_and_utils import (
    INTERNAL_UNKNOWN_STATUS_DESCRIPTIONS,
    KNOWN_SERVING_STATUS_DESCRIPTIONS,
    KNOWN_TERMINATING_STATUS_DESCRIPTIONS,
    RECIDIVIZ_MARKED_COMPLETED,
    RECIDIVIZ_MARKED_STARTED,
)

# Separates the ADCRR movement description from the movement reason within an
# incarceration period's admission_reason_raw_text. Only movements that can represent a
# return to incarceration from community supervision carry a reason suffix; see
# view_incarceration_periods.
MOVEMENT_REASON_DELIMITER = "@@"


new_condition_identifier_strings = [
    "INCREASED",
    "NEW CONDITIONS",
    "NO DRIVING",
    "TAD",
    "CAM",
    "ALCOHOL MONITORING",
    "GPS",
    "CURFEW",
]
treatment_identifier_strings = [
    "MEP",
    "M.E.P.",
    "MRC",
    "PRC",
    "MAT",
    "CHA",
    "TLCR",
    "SAGE",
    "RCBM",
    "CHC",
    "IOP",
    "OIP",
    "CBI",
    "ITH",
    "AA",
    "TREATMENT",
    "INPATIENT",
    "IN PATIENT",
    "IN-PATIENT",
    "IMPATIENT",
    "RESIDENTIAL",
    "DETOXIFICATION",
    "DETOX",
    "REHAB",
    "COUNSELING",
    "ADDICTION RECOVERY PROGRAM",
    "TELEPRACTICE",
    "PRODIGY",
    "THE GUIDANCE CENTER",
    "OASIS",
    "OASUS",
    "DEEP WITHIN",
    "SPECTRUM",
    "COMMUNITY BRIDGES",
    "BORDER HEALTH",
    "BUENA VISTA RECOVERY",
    "GRANITE MOUNTAIN",
    "CROSSROADS",
    "VIVRE",
    "AXIOM",
    "SOBER LIVING",
    "SOUTHWEST BEHAVIORAL",
    "POLARA HEALTH",
    "TERROS",
    "WEST YAVAPAI GUIDANCE CLINIC",
    "NARCOTIC ANONYMOUS",
    "NARCOTICS ANONYMOUS",
    "12 STEP",
]


def parse_ethnicity(
    ## Some ethnicities are only included as a race, so we pipe the race field into this
    ## parser to set ethnicities appropriately.
    raw_text: str,
) -> Optional[StateEthnicity]:
    hispanic_options = [
        "Mexican American",
        "Mexican National",
        "Cuban",
        "Puerto Rican",
        "Peru",
        "Spain",
        "Panama",
        "Boliva",
    ]
    if raw_text:
        ethnicity = raw_text.split("##")[0]
        race = raw_text.split("##")[1]
        if ethnicity in hispanic_options or race in hispanic_options:
            return StateEthnicity.HISPANIC
        return StateEthnicity.NOT_HISPANIC
    return StateEthnicity.INTERNAL_UNKNOWN


def parse_housing_unit_category(
    raw_text: str,
) -> Optional[StateIncarcerationPeriodHousingUnitCategory]:
    """Parse housing unit categories based on current use and custody level of housing unit.
    TODO(#27201): Clarify housing unit, custody level, and "current use" specifics with AZ."""
    if raw_text:
        if raw_text in (
            "Detention-Medical",
            "Detention-Detention",
            "Close-Detention",
            "Intake-Detention",
            "Maximum-Detention",
            "Detention-Mental Health",
            "Close-Protective Custody",
            "Medium-Protective Custody",
            "Maximum-Protective Custody",
            "Minimum-Protective Custody",
            "Detention-Transitory",
        ):
            return StateIncarcerationPeriodHousingUnitCategory.SOLITARY_CONFINEMENT
        return StateIncarcerationPeriodHousingUnitCategory.GENERAL
    return None


def parse_housing_unit_type(
    raw_text: str,
) -> Optional[StateIncarcerationPeriodHousingUnitType]:
    """Parse housing types categories based on current use and custody level of housing unit.
    TODO(#27201): Clarify housing unit, custody level, and "current use" specifics with AZ.
    """
    if raw_text:
        if raw_text in (
            "Intake-Transitory",  # Temporary solitary confinement?
            "Close-Close Management",
            "Close-Sex Offender",
            "Close-Transitory",  # Temporary solitary confinement?
            "Close-Mental Health",  # Mental health solitary confinement?
            "Close-General Population",
            "Minimum-Sex Offender",
            "Minimum-Transitory",  # Temporary solitary confinement?
            "Minimum-DUI",
            "Minimum-General Population",
            "Maximum-General Population",
            "Medium-Transitory",  # Temporary solitary confinement?
            "Medium-Sex Offender",
            "Maximum-Sex Offender",
            "Maximum-Return to Custody",
            "Maximum-Transitory",  # Temporary solitary confinement?
            "Medium-General Population",
            "Maximum-Mental Health",  # Mental health solitary confinement?
            "Medium-Mental Health",  # Mental health solitary confinement?
        ):
            return StateIncarcerationPeriodHousingUnitType.GENERAL

        if raw_text in (
            "Close-Medical",
            "Medium-Medical",
            "Maximum-Medical",
            "Detention-Medical",
        ):
            return StateIncarcerationPeriodHousingUnitType.HOSPITAL

        if raw_text in (
            "Detention-Detention",
            "Close-Detention",
            "Intake-Detention",
            "Maximum-Detention",
        ):
            return (
                StateIncarcerationPeriodHousingUnitType.DISCIPLINARY_SOLITARY_CONFINEMENT
            )
        if raw_text == "Detention-Mental Health":
            return (
                StateIncarcerationPeriodHousingUnitType.MENTAL_HEALTH_SOLITARY_CONFINEMENT
            )
        if raw_text in (
            "Close-Protective Custody",
            "Medium-Protective Custody",
            "Maximum-Protective Custody",
            "Minimum-Protective Custody",
        ):
            return StateIncarcerationPeriodHousingUnitType.PROTECTIVE_CUSTODY

        if raw_text == "Detention-Transitory":
            return (
                StateIncarcerationPeriodHousingUnitType.TEMPORARY_SOLITARY_CONFINEMENT
            )
        return StateIncarcerationPeriodHousingUnitType.INTERNAL_UNKNOWN
    return None


def parse_incident_type(raw_text: str) -> Optional[StateIncarcerationIncidentType]:
    """Parse incarceration incident types based on description of rule violation."""
    if raw_text:
        if raw_text in (
            "POSSESSION OF DRUGS OR NARCOTICS"
            "POSSESSION OR MANUFACTURE OF INTOXICATING SUBSTANCE"
            "PROMOTING PRISON CONTRABAND"
            "POSSESSION OF DRUG PARAPHERNALIA"
            "POSSESSION OF A WEAPON"
            "POSSESSION OF COMMUNICATION DEVICE"
            "POSSESSION OF MINOR OR NUISANCE CONTRABAND"
        ):
            return StateIncarcerationIncidentType.CONTRABAND
        if raw_text == "DISORDERLY CONDUCT":
            return StateIncarcerationIncidentType.DISORDERLY_CONDUCT
        if raw_text == "ESCAPE":
            return StateIncarcerationIncidentType.ESCAPE
        if raw_text in (
            "RESISTING OR DISOBEYING A VERBAL OR WRITTEN ORDER"
            "DISRUPTING AN INSTITUTION COUNT AND/OR BEING OUT OF PLACE"
            "VIOLATION OF ANY PUBLISHED DEPARTMENT OR INSTITUTION RULE"
            "VIOLATION OF VISITATION RULES"
            "OBSTRUCTING STAFF"
            '"TATTOOING, BRANDS, SCARIFICATIONS AND PIERCING"'
            "DISRESPECT TO STAFF"
            "FALSE REPORTING"
            "FAILURE TO MAINTAIN SANITATION REQUIREMENTS"
            "FAILURE TO MAINTAIN GROOMING REQUIREMENTS"
            "SMOKING OR USE OF TOBACCO IN AN UNAUTHORIZED AREA"
        ):
            return StateIncarcerationIncidentType.MINOR_OFFENSE
        if raw_text in (
            "ARSON",
            "FIGHTING",
            "ASSAULT ON INMATE",
            "ASSAULT ON STAFF THAT DID NOT INVOLVE SERIOUS INJURY",
            "AGGRAVATED ASSAULT (INMATE ON INMATE)",
            "ASSAULT (SEXUAL)",
            "ASSAULT ON INMATE",
            "ASSAULT ON STAFF BY THROWING SUBSTANCES",
            "KIDNAPPING/TAKING OF A HOSTAGE",
            "MURDER (1ST DEGREE)",
            "MURDER (2ND DEGREE)",
            "ASSAULT ON STAFF (THAT INVOLVED SERIOUS INJURY)",
            "MANSLAUGHTER",
            "THREATENING OR INTIMIDATING",
            "TAMPERING WITH SECURITY OR SAFETY DEVICES",
        ):
            return StateIncarcerationIncidentType.VIOLENCE
        return StateIncarcerationIncidentType.REPORT
    return StateIncarcerationIncidentType.PRESENT_WITHOUT_INFO


def parse_penalty_type(
    raw_text: str,
) -> Optional[StateIncarcerationIncidentOutcomeType]:
    penalty_type, penalty_type_free_text = str.split(raw_text, sep="@@")
    if penalty_type:
        if penalty_type in ("LOSS OF PRIVILEGE", "LOSS OF VISITS", "NON-CONTACT"):
            return StateIncarcerationIncidentOutcomeType.PRIVILEGE_LOSS
        if penalty_type == "EXTRA DUTY":
            return StateIncarcerationIncidentOutcomeType.DISCIPLINARY_LABOR
        if penalty_type == "RESTITUTION":
            return StateIncarcerationIncidentOutcomeType.FINANCIAL_PENALTY
        if penalty_type in ("EARNED RELEASE CREDITS", "PAROLE CLASS III"):
            return StateIncarcerationIncidentOutcomeType.GOOD_TIME_LOSS
        return StateIncarcerationIncidentOutcomeType.INTERNAL_UNKNOWN
    # When the only outcome is a verbal reprimand, there is often no penalty type listed,
    # and only a note in the free text field.
    if re.search("REPRIMAND", str.upper(penalty_type_free_text)):
        return StateIncarcerationIncidentOutcomeType.WARNING
    # A penalty row with no penalty type or reprimand doesn't say what the sanction was.
    # Whether the incident was dismissed comes from its decision, not from this row.
    return StateIncarcerationIncidentOutcomeType.INTERNAL_UNKNOWN


def parse_staff_caseload_type(raw_text: str) -> Optional[StateStaffCaseloadType]:
    """Parses StateStaffCaseloadType enum values based on a staff member's location,
    since many specialized caseloads are denoted in location fields. We currently assume
    that that is the only place that specialized caseloads are denoted, so any officers
    who do not have a specialized value in their location have a general caseload."""
    if raw_text:
        if raw_text.upper() in (
            "3",  # "ELECTRONIC MONITORING UNIT"
            "36",  # "TUCSON ELECTRONIC MONITORING UNIT"
        ):
            return StateStaffCaseloadType.ELECTRONIC_MONITORING
        if raw_text.upper() == "16":  # "SEX OFFENDER COORDINATION UNIT"
            return StateStaffCaseloadType.SEX_OFFENSE
        if raw_text.upper() == "21":  # "WARRANT SERVICE AND HEARINGS UNIT"
            return StateStaffCaseloadType.OTHER_COURT
        if raw_text.upper() in (
            "25",  # "SPECIAL SUPERVISION UNIT"
            "4",  # "INTERSTATE COMPACT UNIT"
            "27",  # "ADULT ADMINISTRATOR OFFICE"
        ):
            return StateStaffCaseloadType.INTERNAL_UNKNOWN
        return StateStaffCaseloadType.GENERAL
    return StateStaffCaseloadType.INTERNAL_UNKNOWN


def parse_supervision_level(raw_text: str) -> Optional[StateSupervisionLevel]:
    """Parses a person's supervision level based first on whether the admission reason
    for the given subspan means they have absconded or are in custody. If it does not,
    the function checks if the person is designated to be on 35 days or less of supervision.
    If that is also not the case, then their assessed supervision level is used.

    Note: If this function is changed, we should likely change
    US_AZ_SUPERVISION_LEVEL_RAW in state_specific_query_strings.py as well."""

    supervision_level, inmate_type, admission_reason = raw_text.split("@@")

    if admission_reason == "Releasee Abscond":
        return StateSupervisionLevel.ABSCONSION
    if admission_reason in ("Temporary Placement", "In Custody - Other"):
        return StateSupervisionLevel.IN_CUSTODY

    # If a DPP_ID has an indicator that the person is on 35 days or less of supervision,
    # assign them to LIMITED supervision. We will differentiate these from administrative
    # supervision levels assigned below using raw text values.
    if inmate_type:
        if inmate_type == "35 Day":
            return StateSupervisionLevel.LIMITED

    # If neither of the above cases are true, then base supervision level off of the
    # supervision_level field directly.
    if supervision_level:
        if supervision_level == "ADM":
            return StateSupervisionLevel.LIMITED
        if supervision_level in ("MIN", "LOW"):
            return StateSupervisionLevel.MINIMUM
        if supervision_level in ("MED", "MOD"):
            return StateSupervisionLevel.MEDIUM
        if supervision_level in ("INT", "HIG"):
            return StateSupervisionLevel.HIGH
        if supervision_level == "MAX":
            return StateSupervisionLevel.MAXIMUM
        if supervision_level == "UNK":
            return StateSupervisionLevel.EXTERNAL_UNKNOWN
        return StateSupervisionLevel.INTERNAL_UNKNOWN

    # If a person does not have an assigned supervision level and has just begun
    # their period of supervision, assign them to INTAKE.
    if admission_reason == "DPPE START":
        return StateSupervisionLevel.INTAKE

    # If none of the above cases are true, we do not know this person's supervision level.
    return StateSupervisionLevel.PRESENT_WITHOUT_INFO


def parse_custody_level(
    raw_text: str,
) -> Optional[StateIncarcerationPeriodCustodyLevel]:
    """Parse custody level given classification assessment results."""
    if raw_text:
        level = raw_text.split("-")[1].upper()
        if level == "INTAKE":
            return StateIncarcerationPeriodCustodyLevel.INTAKE
        if level == "MINIMUM":
            return StateIncarcerationPeriodCustodyLevel.MINIMUM
        if level == "MEDIUM":
            return StateIncarcerationPeriodCustodyLevel.MEDIUM
        if level == "MAXIMUM":
            return StateIncarcerationPeriodCustodyLevel.MAXIMUM
        if level == "CLOSE":
            return StateIncarcerationPeriodCustodyLevel.CLOSE
        if level == "DETENTION":
            return StateIncarcerationPeriodCustodyLevel.SOLITARY_CONFINEMENT
        if level == "UNKNOWN":
            return StateIncarcerationPeriodCustodyLevel.EXTERNAL_UNKNOWN
        # If there is no custody level information provided, the person has not yet
        # been assigned one.
        return StateIncarcerationPeriodCustodyLevel.INTAKE
    return StateIncarcerationPeriodCustodyLevel.INTERNAL_UNKNOWN


def parse_incarceration_admission_reason_from_movement_reason(
    raw_text: str,
) -> StateIncarcerationPeriodAdmissionReason:
    """Returns REVOCATION for an admission whose raw text carries an ADCRR movement
    reason.

    view_incarceration_periods only appends a movement reason to movement codes that
    represent a return to incarceration from community supervision, and every one of
    those already maps to REVOCATION on its own. That gate in the SQL is the single
    source of truth for which admissions qualify, so this does not re-enumerate the
    codes -- it only asserts that the caller routed here correctly.
    """
    if MOVEMENT_REASON_DELIMITER not in raw_text:
        raise ValueError(
            f"Expected a movement reason delimited by "
            f"[{MOVEMENT_REASON_DELIMITER}] in admission reason raw text "
            f"[{raw_text}]. This parser should only be reached for admissions whose "
            f"movement reason is non-null."
        )
    return StateIncarcerationPeriodAdmissionReason.REVOCATION


def parse_supervision_violation_type(raw_text: str) -> StateSupervisionViolationType:
    (
        violation_type_description,
        violation_type_misdemeanor,
        violation_type_felony,
        sanction_type,
        intervention_type,
    ) = raw_text.split("@@")

    if (
        "Technical Violation Warrant" in violation_type_description
        or "1071" in violation_type_description
    ):
        return StateSupervisionViolationType.TECHNICAL
    if violation_type_description == "Absconder Warrant":
        return StateSupervisionViolationType.ABSCONDED
    if violation_type_felony == "Y":
        return StateSupervisionViolationType.FELONY
    if violation_type_misdemeanor == "Y":
        return StateSupervisionViolationType.MISDEMEANOR
    if sanction_type or intervention_type:
        return StateSupervisionViolationType.TECHNICAL
    return StateSupervisionViolationType.INTERNAL_UNKNOWN


def parse_supervision_violation_response_decision(
    raw_text: str,
) -> StateSupervisionViolationResponseDecision:
    """This function parses supervision violation responses based on common values of the free-text
    sanction, intervention, and violation result fields. There are many options since these
    fields are not standardized and come from multiple tables."""

    (
        violation_result,
        violation_result_status,
        sanction_type,
        intervention_type,
    ) = raw_text.upper().split("@@")

    treatment_identifier_strings_regex = "|".join(treatment_identifier_strings)
    new_condition_identifier_strings_regex = "|".join(new_condition_identifier_strings)

    if violation_result_status in (
        "QUASHED",
        "CANCELLED",
        "REJECTED",
        "WAIVED",
        "WAIVED AT PC HEARING",
    ):
        return StateSupervisionViolationResponseDecision.VIOLATION_UNFOUNDED
    if (
        violation_result in ("REVOCATION", "RECISSION")
        or violation_result_status == "REVOKED"
    ):
        return StateSupervisionViolationResponseDecision.REVOCATION
    if "COMMUNITY SERVICE" in sanction_type or "SANCTION DAYS AT CCRC" in sanction_type:
        return StateSupervisionViolationResponseDecision.COMMUNITY_SERVICE
    if "REPRIMAND" in sanction_type:
        return StateSupervisionViolationResponseDecision.WARNING
    if (intervention_type and not sanction_type) or (
        "NONE" in sanction_type and not violation_result
    ):
        return StateSupervisionViolationResponseDecision.CONTINUANCE

    # Use list of new condition identifiers in a regex to identify sanctions that
    # call for new supervision conditions to be imposed.
    if re.search(new_condition_identifier_strings_regex, sanction_type) is not None:
        return StateSupervisionViolationResponseDecision.NEW_CONDITIONS

    if "RESTRICT" in sanction_type or "PRIVILEGE" in sanction_type:
        return StateSupervisionViolationResponseDecision.PRIVILEGES_REVOKED

    # Use list of treatment in field identifiers in a regex to identify sanctions that
    # call for treatment in the field.
    if re.search(treatment_identifier_strings_regex, sanction_type) is not None:
        return StateSupervisionViolationResponseDecision.TREATMENT_IN_FIELD

    # This will only be used if there is a sanction with type OTHER and no more specific
    # classification possible.
    if sanction_type.startswith("OTHER|"):
        return StateSupervisionViolationResponseDecision.OTHER

    # This will only be used if there is a warrant with no more specific classification possible.
    if violation_result:
        return StateSupervisionViolationResponseDecision.WARRANT_ISSUED
    return StateSupervisionViolationResponseDecision.INTERNAL_UNKNOWN


def parse_sentence_status(raw_text: str) -> StateSentenceStatus:
    # Just in case :)
    raw_text = raw_text.upper()

    if (
        raw_text == RECIDIVIZ_MARKED_STARTED
        or raw_text in KNOWN_SERVING_STATUS_DESCRIPTIONS
    ):
        return StateSentenceStatus.SERVING

    if (
        raw_text == RECIDIVIZ_MARKED_COMPLETED
        or raw_text in KNOWN_TERMINATING_STATUS_DESCRIPTIONS
    ):
        return StateSentenceStatus.COMPLETED

    if raw_text == "COMMUTED":
        return StateSentenceStatus.COMMUTED

    if raw_text == "MODIFICATION SENT":
        return StateSentenceStatus.AMENDED

    if raw_text in INTERNAL_UNKNOWN_STATUS_DESCRIPTIONS:
        return StateSentenceStatus.INTERNAL_UNKNOWN

    raise ValueError(f"Unknown sentence status: {raw_text}")


def parse_program_assignment_participation_status(
    raw_text: str,
) -> StateProgramAssignmentParticipationStatus:
    """
    Parse program assignment participation status, inferring discharge status when
    enrollment status indicates active participation but discharge dates are present.
    """
    enroll_status, change_reason, discharge_indicator = raw_text.split("@@")

    # Define the mapping from ENROLL_STATUS to participation status
    if enroll_status == "Completed But Failed":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_UNSUCCESSFUL
    if enroll_status == "Removed-Roster":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_UNSUCCESSFUL
    if enroll_status == "Did Not Complete":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_UNSUCCESSFUL
    if enroll_status == "Completed":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_SUCCESSFUL
    if enroll_status == "Refused Program":
        return StateProgramAssignmentParticipationStatus.REFUSED
    if enroll_status == "Not Participating - Cycle Cancelled":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_OTHER
    if enroll_status == "Not-Participating - Transfer":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_OTHER
    if enroll_status == "Not Participating - Released":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_OTHER
    if enroll_status == "Not Participating":
        return StateProgramAssignmentParticipationStatus.DISCHARGED_OTHER
    if (
        enroll_status == "Administrative Discharge from Program"
        or "Admin Discharge" in change_reason
    ):
        return StateProgramAssignmentParticipationStatus.DISCHARGED_UNKNOWN

    # Handle inference logic for "Participating" and "Enrolled" statuses
    if enroll_status in ("Participating", "Enrolled"):
        if discharge_indicator == "HAS_DISCHARGE_DATE":
            # Infer discharge status when enrollment status suggests active participation
            # but discharge dates are present
            return StateProgramAssignmentParticipationStatus.DISCHARGED_UNKNOWN
        return StateProgramAssignmentParticipationStatus.IN_PROGRESS

    # If we don't recognize the enrollment status, return INTERNAL_UNKNOWN
    return StateProgramAssignmentParticipationStatus.INTERNAL_UNKNOWN
