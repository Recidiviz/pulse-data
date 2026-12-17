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
"""Options eOMIS offers on the US_CO Supervision Contact screen (PPSS034B), one
enum per select.

Each enum value is the code eOMIS posts for that option, and each label is the
option text eOMIS shows. For example, an in-person meeting at the office is
UsCoContactLocation.OFFICE ("OV2", "Office") with UsCoContactMethod.OFFENDER_FTF
("2", "Offender FTF").
"""
from enum import Enum


class UsCoContactLocation(Enum):
    """Contact Location (CDCNTTYP) options eOMIS offers the Recidiviz service account
    on the Supervision Contact screen."""

    AFTER_HOURS_VISIT = "AH"
    BI_CALL_CENTER = "BIC"
    CCC_VISIT = "HW2"
    COUNTY_JAIL_VISIT = "JV2"
    COURT_VISIT = "CT2"
    DRIVE_BY_VISIT = "DB"
    FAMILY_MEMBER_RESIDENCE = "FM"
    FIELD_CONTACT = "FC2"
    HOSPITAL_VISIT = "HP2"
    HOST_SITE_VISIT = "HV2"
    LOCAL_POLICE_VISIT = "LP"
    NON_RELATIVE_RESIDENCE = "NR"
    OFFICE = "OV2"
    PLACEMENT_VISIT = "PL"
    PRISON_VISIT = "PR2"
    REVOCATION_HEARING_SCHEDULED = "RHS"
    SCHOOL_VISIT = "SCH"
    SERVICE_PROVIDER_VISIT = "AT2"
    SOCIAL_SERVICE_VISIT = "SS"
    TREATMENT_PROVIDER = "TPX"
    VIDEO_VISIT = "VV"
    WAGEES_VISIT = "WAG"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this location."""
        return _CONTACT_LOCATION_LABELS[self]


_CONTACT_LOCATION_LABELS: dict[UsCoContactLocation, str] = {
    UsCoContactLocation.AFTER_HOURS_VISIT: "After Hours Visit",
    UsCoContactLocation.BI_CALL_CENTER: "BI Call Center",
    UsCoContactLocation.CCC_VISIT: "CCC Visit",
    UsCoContactLocation.COUNTY_JAIL_VISIT: "County Jail Visit",
    UsCoContactLocation.COURT_VISIT: "Court Visit",
    UsCoContactLocation.DRIVE_BY_VISIT: "Drive By Visit",
    UsCoContactLocation.FAMILY_MEMBER_RESIDENCE: "Family Member Resd.",
    UsCoContactLocation.FIELD_CONTACT: "Field Contact",
    UsCoContactLocation.HOSPITAL_VISIT: "Hospital Visit",
    UsCoContactLocation.HOST_SITE_VISIT: "Host Site Visit",
    UsCoContactLocation.LOCAL_POLICE_VISIT: "Local Police Visit",
    UsCoContactLocation.NON_RELATIVE_RESIDENCE: "Non-Relative Resd.",
    UsCoContactLocation.OFFICE: "Office",
    UsCoContactLocation.PLACEMENT_VISIT: "Placement Visit",
    UsCoContactLocation.PRISON_VISIT: "Prison Visit",
    UsCoContactLocation.REVOCATION_HEARING_SCHEDULED: "Revocation Hearing Scheduled",
    UsCoContactLocation.SCHOOL_VISIT: "School Visit",
    UsCoContactLocation.SERVICE_PROVIDER_VISIT: "Service Provider Visit",
    UsCoContactLocation.SOCIAL_SERVICE_VISIT: "Social Service Visit",
    UsCoContactLocation.TREATMENT_PROVIDER: "Treatment Provider",
    UsCoContactLocation.VIDEO_VISIT: "Video Visit",
    UsCoContactLocation.WAGEES_VISIT: "WAGEES Visit",
}


class UsCoContactMethod(Enum):
    """Contact Method (CDCNTMTD) options on the Supervision Contact screen. eOMIS
    offers every method for every contact location."""

    INITIAL_OFFENDER_FTF = "1"
    OFFENDER_FTF = "2"
    COLLATERAL_FTF = "3"
    OFFENDER_PHONE = "4"
    COLLATERAL_PHONE = "5"
    ATTEMPT_NO_CONTACT = "6"
    PROVIDER_MEETING_FTF = "7"
    RE_ENTRY_FTF = "8"
    EQUIPMENT = "A"
    CASE_MANAGEMENT = "B"
    TEXT_MESSAGE_EMAIL = "C"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this method."""
        return _CONTACT_METHOD_LABELS[self]


_CONTACT_METHOD_LABELS: dict[UsCoContactMethod, str] = {
    UsCoContactMethod.INITIAL_OFFENDER_FTF: "Initial Offender FTF",
    UsCoContactMethod.OFFENDER_FTF: "Offender FTF",
    UsCoContactMethod.COLLATERAL_FTF: "Collateral FTF",
    UsCoContactMethod.OFFENDER_PHONE: "Offender Phone",
    UsCoContactMethod.COLLATERAL_PHONE: "Collateral Phone",
    UsCoContactMethod.ATTEMPT_NO_CONTACT: "Attempt/No Contact",
    UsCoContactMethod.PROVIDER_MEETING_FTF: "Provider Meeting FTF",
    UsCoContactMethod.RE_ENTRY_FTF: "Re-entry FTF",
    UsCoContactMethod.EQUIPMENT: "Equipment",
    UsCoContactMethod.CASE_MANAGEMENT: "Case Management",
    UsCoContactMethod.TEXT_MESSAGE_EMAIL: "Text Message/Email",
}


class UsCoEmploymentStatus(Enum):
    """Employment Status options on the Supervision Contact screen. The field is
    optional for every contact location in UsCoContactLocation."""

    FULL_TIME = "A"
    PART_TIME = "E"
    HOMEMAKER = "H"
    ATTENDING_SCHOOL_GED = "J"
    OTHER_REGULAR_INCOME = "M"
    NEED_BASED_INCOME = "Q"
    UNEMPLOYED_NOT_SEEKING = "U"
    UNEMPLOYED_SEEKING = "V"
    UNKNOWN = "Z"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this employment status."""
        return _EMPLOYMENT_STATUS_LABELS[self]


_EMPLOYMENT_STATUS_LABELS: dict[UsCoEmploymentStatus, str] = {
    UsCoEmploymentStatus.FULL_TIME: "Full Time Employment (> 30 hrs/wk)",
    UsCoEmploymentStatus.PART_TIME: "Part Time Employment (<= 30 hrs/wk)",
    UsCoEmploymentStatus.HOMEMAKER: "Homemaker",
    UsCoEmploymentStatus.ATTENDING_SCHOOL_GED: "Attending School/GED Classes",
    UsCoEmploymentStatus.OTHER_REGULAR_INCOME: (
        "Receiving Other Regular Income (disability, retirement)"
    ),
    UsCoEmploymentStatus.NEED_BASED_INCOME: (
        "Receiving Need-Based Income(unemployment,OAP,Child Support)"
    ),
    UsCoEmploymentStatus.UNEMPLOYED_NOT_SEEKING: "Unemployed - Not Seeking",
    UsCoEmploymentStatus.UNEMPLOYED_SEEKING: "Unemployed - Seeking",
    UsCoEmploymentStatus.UNKNOWN: "Unknown",
}


class UsCoContactCode(Enum):
    """Contact Codes (CO_CONTACTCODE) Recidiviz can add to a Supervision Contact.
    eOMIS offers more codes than these."""

    DIRECTIVE_LAWFUL_ORDER = "035"
    EMPLOYMENT_VERIFICATION = "043"
    EQUIPMENT = "008"
    MOTIVATIONAL_INTERVIEW = "301"
    VERBAL_REVIEW_OF_RULES = "101"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this contact code."""
        return _CONTACT_CODE_LABELS[self]


_CONTACT_CODE_LABELS: dict[UsCoContactCode, str] = {
    UsCoContactCode.DIRECTIVE_LAWFUL_ORDER: "035-DIRECTIVE/LAWFUL ORDER",
    UsCoContactCode.EMPLOYMENT_VERIFICATION: "043-EMPLOYMENT VERIFICATION",
    UsCoContactCode.EQUIPMENT: "008-EQUIPMENT",
    UsCoContactCode.MOTIVATIONAL_INTERVIEW: "301-MOTIVATIONAL INTERVIEW",
    UsCoContactCode.VERBAL_REVIEW_OF_RULES: "101-VERBAL REVIEW OF RULES",
}


class UsCoEmploymentVerificationType(Enum):
    """Verification Type options for contact code 043 (Employment Verification).
    The field is optional."""

    CFTF_AT_JOB_SITE = "1"
    CPC_WITH_EMPLOYER = "2"
    OFTF_AT_JOB_SITE = "3"
    PAY_CHECK_STUB = "4"
    STILL_UNEMPLOYED = "5"
    OTHER = "6"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this verification type."""
        return _EMPLOYMENT_VERIFICATION_TYPE_LABELS[self]


_EMPLOYMENT_VERIFICATION_TYPE_LABELS: dict[UsCoEmploymentVerificationType, str] = {
    UsCoEmploymentVerificationType.CFTF_AT_JOB_SITE: "CFTF at Job Site",
    UsCoEmploymentVerificationType.CPC_WITH_EMPLOYER: "CPC with Employer",
    UsCoEmploymentVerificationType.OFTF_AT_JOB_SITE: "OFTF at Job Site",
    UsCoEmploymentVerificationType.PAY_CHECK_STUB: "Pay Check Stub",
    UsCoEmploymentVerificationType.STILL_UNEMPLOYED: "Still Unemployed",
    UsCoEmploymentVerificationType.OTHER: "Other",
}


class UsCoEquipmentStatus(Enum):
    """Status options for contact code 008 (Equipment). The field is mandatory."""

    BOX_BAD = "001"
    EQUIPMENT_CHECK_ALL_GOOD = "002"
    EQUIPMENT_PICKUP = "003"
    GPS_PACK_BAD = "004"
    STRAP_BAD = "005"

    @property
    def label(self) -> str:
        """Returns the option text eOMIS shows for this equipment status."""
        return _EQUIPMENT_STATUS_LABELS[self]


_EQUIPMENT_STATUS_LABELS: dict[UsCoEquipmentStatus, str] = {
    UsCoEquipmentStatus.BOX_BAD: "Box Bad",
    UsCoEquipmentStatus.EQUIPMENT_CHECK_ALL_GOOD: "Equipment Check - All Good",
    UsCoEquipmentStatus.EQUIPMENT_PICKUP: "Equipment Pickup",
    UsCoEquipmentStatus.GPS_PACK_BAD: "GPS Pack Bad",
    UsCoEquipmentStatus.STRAP_BAD: "Strap Bad",
}
