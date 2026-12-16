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
"""This module has reusable strings for various MI specific query fragments and constants referenced in multiple spots in our codebase."""
from datetime import date

# assessment_class_raw_text values of the COMPAS scales that set a person's risk
# level. Other COMPAS scales also map to StateAssessmentClass.RISK.
COMPAS_RISK_LEVEL_SCALE_CLASS_RAW_TEXTS: list[str] = [
    "7/8",  # Violent Recidivism Risk/General Recidivism Risk
    "72/73",  # General Recidivism Risk (Conviction)/Violent Recidivism Risk (Conviction)
    "8042/8043",  # MDOC Non-VFO Risk (Conviction)/MDOC VFO Risk (Conviction)
    "8138/8139",  # MDOC Non-VFO Risk (Conviction)/MDOC VFO Risk (Conviction)
    "4139/4140",  # MDOC Male Core Non-VFO Risk Scale/VFO Risk Scale (Conviction)
    "4141/4142",  # MDOC Female Core Non-VFO Risk Scale/VFO Risk Scale (Conviction)
]

# Offense numbers that MI's 2026 classification policy treats as violent. Each is
# matched against the last two digits of a three-digit misconduct offense code, so the
# accomplice, attempt, and conspiracy variants of each offense count too.
CLASSIFICATION_2026_VIOLENT_OFFENSE_NUMBERS: list[str] = [
    "02",  # FELONY
    "03",  # ASSAULT RESULTING IN SERIOUS PHYSICAL INJURY - PRISONER VICTIM
    "04",  # ASSAULT RESULTING IN SERIOUS PHYSICAL INJURY - STAFF VICTIM
    "05",  # ASSAULT RESULTING IN SERIOUS PHYSICAL INJURY - OTHER VICTIM
    "07",  # ASSAULT AND BATTERY - PRISONER VICTIM
    "08",  # ASSAULT AND BATTERY - STAFF VICTIM
    "09",  # ASSAULT AND BATTERY - OTHER VICTIM
    "10",  # HOMICIDE
    "11",  # ASSAULT AND BATTERY - PRISONER VICTIM
    "15",  # ASSAULT AND BATTERY - STAFF VICTIM
    "16",  # ASSAULT AND BATTERY - OTHER VICTIM
    "13",  # SEXUAL ASSAULT
    "51",  # SEXUAL ASSAULT - ABUSIVE SEXUAL CONTACT
    "52",  # SEXUAL ASSAULT - STAFF VICTIM
    "53",  # SEXUAL ASSAULT - OTHER VICTIM
    "22",  # INCITE TO RIOT OR STRIKE
]

# Date when Michigan migrated from OMNI to COMS for supervision data
COMS_MIGRATION_DATE = date(2023, 8, 14)

# Facilities in the 2026 classification pilot, mapped to the date each facility starts
# classifying residents under the 2026 policy. Keys are the COMS facility names, which
# is what COMS_Housing.Facility and incarceration period facility hold.
CLASSIFICATION_2026_PILOT_FACILITY_START_DATES: dict[str, date] = {
    "CARSON CITY CORRECTIONAL FACILITY": date(2026, 12, 16),  # DRF
    "IONIA CORRECTIONAL FACILITY": date(2026, 12, 16),  # ICF
    "BELLAMY CREEK CORRECTIONAL FACILITY": date(2026, 12, 16),  # IBC
    "LAKELAND CORRECTIONAL FACILITY": date(2026, 12, 16),  # LCF
}


def classification_2026_pilot_facility_start_dates_sql() -> str:
    """Returns a SQL subquery with one row per 2026 classification pilot facility, with
    columns facility and pilot_start_date. For example:

        facility                             pilot_start_date
        CARSON CITY CORRECTIONAL FACILITY    2026-12-16
        BELLAMY CREEK CORRECTIONAL FACILITY  2026-12-16
    """
    rows = ", ".join(
        f"STRUCT('{facility}' AS facility, DATE '{start_date.isoformat()}' AS pilot_start_date)"
        for facility, start_date in CLASSIFICATION_2026_PILOT_FACILITY_START_DATES.items()
    )
    return f"SELECT * FROM UNNEST([{rows}])"


ACTIVE_SUPERVISION_STATUSES = """
      'Parole',
      'Delayed Sentence',
      'Interstate Compact Parole',
      'Interstate Compact Probation',
      'Probation'
"""


def security_level_rank_clause(level_column: str) -> str:
    """Returns SQL that ranks the roman-numeral security level in level_column."""
    return f"CASE {level_column} WHEN 'I' THEN 1 WHEN 'IS' THEN 1 WHEN 'II' THEN 2 WHEN 'IV' THEN 4 WHEN 'V' THEN 5 END"
