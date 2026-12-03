#  Recidiviz - a data platform for criminal justice reform
#  Copyright (C) 2022 Recidiviz, Inc.
#
#  This program is free software: you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program.  If not, see <https://www.gnu.org/licenses/>.
#  =============================================================================
"""Custom parser functions for US_TN. Can be referenced in an ingest view manifest
like this:

my_flat_field:
    $custom:
        $function: us_tn_custom_parsers.<function name>
        $args:
            arg_1: <expression>
            arg_2: <expression>
"""
import datetime
from typing import Optional

from recidiviz.common.constants.state.state_sentence import StateSentenceStatus
from recidiviz.common.constants.state.state_shared_enums import StateCustodialAuthority
from recidiviz.common.constants.state.state_supervision_sentence import (
    StateSupervisionSentenceSupervisionType,
)
from recidiviz.common.str_field_utils import parse_days_from_duration_pieces
from recidiviz.ingest.direct.regions.us_tn.constants import (
    CLASSIFICATION_2026_VIOLENT_INFRACTION_CODES,
    TOMIS_2_0_GO_LIVE_DATE,
)


def parse_supervision_type(raw_text: str) -> StateSupervisionSentenceSupervisionType:
    """
    Returns the supervision type of a supervision sentence.
    """
    # TODO(#10923): Remove custom parser once multiple columns can be used to determine enum value.
    sentence_status, suspended_to_probation, sentenced_to = raw_text.split("-")
    if suspended_to_probation == "S" or sentence_status == "PB":
        return StateSupervisionSentenceSupervisionType.PROBATION
    if sentence_status == "CC" or (sentence_status == "IN" and sentenced_to == "CC"):
        return StateSupervisionSentenceSupervisionType.COMMUNITY_CORRECTIONS

    return StateSupervisionSentenceSupervisionType.EXTERNAL_UNKNOWN


def parse_sentence_status(raw_text: str) -> StateSentenceStatus:
    """
    Returns the StateSentenceStatus associated with the sentence action and sentence status columns.
    """
    # TODO(#10923): Remove custom parser once multiple columns can be used to determine enum value.
    sentence_action, sentence_status = raw_text.split("-")
    if sentence_action == "CMTA":
        return StateSentenceStatus.COMMUTED
    if sentence_action == "PARA":
        return StateSentenceStatus.PARDONED
    if sentence_action == "RLSD":
        return StateSentenceStatus.SUSPENDED
    if sentence_action in ("VRVC", "VRVP", "JRPR", "JRCC"):
        return StateSentenceStatus.REVOKED
    if sentence_status in ("AC", "CC", "PB"):
        return StateSentenceStatus.SERVING
    if sentence_status == "IN":
        return StateSentenceStatus.COMPLETED

    return StateSentenceStatus.EXTERNAL_UNKNOWN


def parse_custodial_authority(raw_text: str) -> StateCustodialAuthority:
    """
    Returns the StateCustodialAuthority associated with an incarceration period using the site and site type columns.
    """
    start_movement_type, start_movement_reason, site_type, site = raw_text.split("-")

    if (
        (start_movement_type == "FAOJ" and start_movement_reason == "OUTCT")
        or start_movement_type == "FACT"
        or start_movement_type == "FAFH"
    ):
        return StateCustodialAuthority.STATE_PRISON
    if (
        # The following sites are all courts.
        # TODO(#2912): We actually can't be sure what the custodial authority is for people in these courts -
        # they may be the responsibility of the state DOC (STATE_PRISON) or county based on where they've
        # been transferred from. We ideally would use this logic to hydrate a new `facility_type` or `location_type`
        # enum that allows us to differentiate between JAIL/PRISON/COUR and potentially more.
        site in ("019", "033", "046", "047", "054", "057", "075", "079", "082")
        or site_type == "JA"
    ):
        return StateCustodialAuthority.COUNTY
    if site_type == "IN":  # Institution
        return StateCustodialAuthority.STATE_PRISON
    if site_type in (
        "PA",  # Parole Office
        "PR",  # Probation Office
        "PX",
    ):  # Parole and Probation Office
        return StateCustodialAuthority.SUPERVISION_AUTHORITY
    if site_type is None or site_type in (
        "BC",  # Bootcamp (No longer in use)
        "CC",  # Usually, but not always, describes a community corrections facility.
        "CV",  # Conversion (Deprecated after 1992)
        "IJ",  # Institutional Juvenile
        "TC",  # TN DOC Central Office
    ):
        # TODO(#9421): Update mapping when we have support for community corrections
        return StateCustodialAuthority.INTERNAL_UNKNOWN

    return StateCustodialAuthority.INTERNAL_UNKNOWN


def parse_custodial_authority_micase(raw_text: str) -> StateCustodialAuthority:
    """
    MiCase (TOMIS 2.0) counterpart to parse_custodial_authority, using
    view_incarceration_periods.py's admission_movement_code,
    admission_movement_reason, site_type, and site columns in place
    of legacy's StartMovementType, StartMovementReason, SiteType, and Site.
    Separated by '|' rather than '-': several real movement_reason values
    (e.g. "ADMIN-DEC", "TO-CTP") contain a literal hyphen, which would break
    a '-'.split() the way legacy's own reason vocabulary never does.

    TODO(TN-1950): best-guess mapping, not yet empirically validated against
    real data the way parse_custodial_authority's site_type/site branches
    were. site_type here uses MiCase's own coarser PRISON_TYPE_ID vocabulary
    (DOC/CJAIL/JDOC/CO/MOCK, plus the synthetic 'HOSPITAL'/'OFFICE' values
    view_incarceration_periods.py adds) rather than legacy's 14-value
    SiteType, so there's no PA/PR/PX-equivalent to check directly -- the
    synthetic 'OFFICE' value is this view's own analog instead.
    """
    movement_code, movement_reason, site_type, site = raw_text.split("|")

    if (
        (movement_code == "FAOJ" and movement_reason == "OUTCT")
        or movement_code == "FACT"
        or movement_code == "FAFH"
    ):
        return StateCustodialAuthority.STATE_PRISON
    if (
        site in ("019", "033", "046", "047", "054", "057", "075", "079", "082")
        or site_type == "CJAIL"
    ):
        return StateCustodialAuthority.COUNTY
    if site_type in ("DOC", "JDOC"):
        return StateCustodialAuthority.STATE_PRISON
    if site_type == "OFFICE":
        return StateCustodialAuthority.SUPERVISION_AUTHORITY

    return StateCustodialAuthority.INTERNAL_UNKNOWN


def get_punishment_days(
    months: str, weeks: str, days: str, hours: str, effective_date: str
) -> Optional[str]:
    if months or days or weeks or hours:
        # TN sometimes uses 9999 as the year for dates, we cannot use these because they will not parse
        start_dt_str = None if "9999" in effective_date else effective_date
        return str(
            parse_days_from_duration_pieces(
                years_str=None,
                months_str=months,
                weeks_str=weeks,
                days_str=days,
                hours_str=hours,
                start_dt_str=start_dt_str,
            )
        )
    return None


def parse_incarceration_incident_is_violent(
    infraction_code: str, offense_class: str
) -> bool:
    """Returns whether TN's 2026 classification policy treats an incident as violent,
    which requires a Class A incident whose infraction code is on the violent list."""
    return (
        offense_class == "A"
        and infraction_code in CLASSIFICATION_2026_VIOLENT_INFRACTION_CODES
    )


def role_period_is_included_given_tomis_2_0_status(
    start_date: str, tomis_2_0_enabled: bool
) -> bool:
    """Whether this legacy TOMIS 1.0 role or location period should still be emitted
    (shared by both us_tn_StaffRoleLocationPeriods.yaml's role_periods and
    location_periods blocks). Once TOMIS 2.0 is enabled, periods starting on or after
    TOMIS_2_0_GO_LIVE_DATE are covered by view_StaffRolePeriods_v2 or
    view_StaffLocationPeriods_v2 instead.
    """
    if not tomis_2_0_enabled:
        return True
    return datetime.date.fromisoformat(start_date[:10]) < datetime.date.fromisoformat(
        TOMIS_2_0_GO_LIVE_DATE
    )


def end_date_for_tomis_2_0_status(end_date: str, tomis_2_0_enabled: bool) -> str:
    """This role or location period's end date (shared by both
    us_tn_StaffRoleLocationPeriods.yaml's role_periods and location_periods blocks).
    Unchanged unless TOMIS 2.0 is enabled, in which case it is clamped to
    TOMIS_2_0_GO_LIVE_DATE so it does not overlap with view_StaffRolePeriods_v2's
    or view_StaffLocationPeriods_v2's periods.
    """
    if not tomis_2_0_enabled:
        return end_date
    # TODO(TN-1961): swap this to be TOMIS_2_0_GO_LIVE_DATE before go-live date
    if not end_date or datetime.date.fromisoformat(
        end_date[:10]
    ) > datetime.date.fromisoformat(TOMIS_2_0_GO_LIVE_DATE):
        return TOMIS_2_0_GO_LIVE_DATE
    return end_date
