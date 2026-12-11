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
"""Reusable constants referenced in multiple spots in our codebase for US_TN."""

import datetime
from enum import Enum
from typing import Optional

TOMIS_2_0_GO_LIVE_DATE = "2026-11-16"

# Three facility pairs (WTRC/WTSP, DSNF/SPND, MLTC/MLRC) are real, distinct
# MiCase PRISON_IDs for what legacy treats as a single Site -- and MiCase's mapping was
# not applied consistently across tables. each key is the bed-assignment-side code;
# each value is the movement-side code (and now also legacy's own Site convention)
# it should be treated as equivalent to.
FACILITY_COMPLEX_CODE_CROSSWALK: dict[str, str] = {
    "WTRC": "WTSP",
    "DSNF": "SPND",
    "MLTC": "MLRC",
}


class TnInfractionType(Enum):
    """Every disciplinary infraction code (VIOLENCE_CODE for v2, InfractionType for
    v1) observed in real ingest data: T1_ prefixed members are legacy TOMIS 1.0 codes
    (used by both the v1 and v2 ingest mappings), T2_ prefixed members are MiCase's new
    numeric codes (v2 only).

    Raising on an unrecognized value is intentional:
    VIOLENCE_CODE is a LOOKUPS-backed value TN can rename (with spaces or capitals) or
    recode at any time with no warning to us, so a crash here means a code changed or a
    new one appeared like a normal enum parsing error.

    As of 12/8/26, this error is caught explicitly in ingest but work in TODO(TN-1892)
    will handle this more usefully.
    """

    # T1: legacy TOMIS 1.0 / original MiCase infraction codes, used by both the v1
    # (TOMIS 1.0) and v2 (MiCase) ingest mappings.
    T1_ACM = "ACM"  # ABSCOND CUSTODY - MINIMUM SECURITY
    T1_ADS = "ADS"  # ATTEMPT TO ALTER DRUG SCREEN
    T1_AES = "AES"  # ATTEMPTED ESCAPE-SUPERVISION
    T1_AIE = "AIE"  # ATTEMPT TO INTIMIDATE EMPLOYEE
    T1_AOO = "AOO"  # ASSAULT OFFENDER - WITHOUT WEAPON
    T1_AOS = "AOS"  # ASSAULT ON STAFF
    T1_AOW = "AOW"  # ASSAULT OFFENDER - WEAPON
    T1_ARS = "ARS"  # ARSON-PROP DAMAGE UNDER 500
    T1_ASJ = "ASJ"  # ASSAULT STAFF NO INJURY
    T1_ASK = "ASK"  # ASSAULT OFFENDER NO INJURY
    T1_ASL = "ASL"  # ASSAULT
    T1_ASM = "ASM"  # ASSAULT VISITOR NO INJURY
    T1_ASO = "ASO"  # ASSAULT STAFF - WITHOUT WEAPON
    T1_ASU = "ASU"  # ATTEMPTED SUICIDE
    T1_ASW = "ASW"  # ASSAULT STAFF - WEAPON
    T1_AVO = "AVO"  # ASSAULT VISITOR/GUEST - WITHOUT WEAPON
    T1_BOT = "BOT"  # BREACH OF TRUST
    T1_BUR = "BUR"  # BURGLARY
    T1_CON = "CON"  # CONTRABAND
    T1_CVS = "CVS"  # CONSPIRACY TO VIOLATE STATE LAW
    T1_DFN = "DFN"  # DEFIANCE
    T1_DIS = "DIS"  # DISTURBANCE-MINOR
    T1_DPO = "DPO"  # DRUG POSSESSION
    T1_DPP = "DPP"  # DESTRUCTION OF PERSONAL PROPERTY
    T1_DRI = "DRI"  # DRINKING
    T1_DRP = "DRP"  # DRUGS PARAPHERNALIA
    T1_DRS = "DRS"  # DRUG SELLING/POSSESSION/USE
    T1_DRV = "DRV"  # DRESS CODE VIOLATION
    T1_DSP = "DSP"  # DESTRUCTION OF STATE PROP
    T1_DSR = "DSR"  # DISRESPECT
    T1_ESC = "ESC"  # ESCAPE-MIN SEC UNIT
    T1_EXT = "EXT"  # EXTORTION
    T1_FAL = "FAL"  # FAL/ALT/FOR NAME OFF DOC
    T1_FCM = "FCM"  # FAIL TO COMPLETE MEDICAL APPT
    T1_FIG = "FIG"  # FIGHTING
    T1_FIR = "FIR"  # FIRE-PROP DAMAGE UNDER 500
    T1_FLD = "FLD"  # FLOODING THE WALK/CELL
    T1_FRG = "FRG"  # FORGERY
    T1_FRS = "FRS"  # FAILURE TO REPORT AS SCHEDULED
    T1_FTE = "FTE"  # FAILURE TO TURN IN EARNINGS
    T1_FTR = "FTR"  # FAILURE TO RETURN PASS/FURLOUGH
    T1_FVI = "FVI"  # FURLOUGH VIOLATION
    T1_GAG = "GAG"  # GAMBLING/GAMING
    T1_HOM = "HOM"  # HOMICIDE
    T1_HOR = "HOR"  # HORSEPLAY
    T1_IAL = "IAL"  # INTOXICANTS-ALCOHOL
    T1_IDR = "IDR"  # INTOXICATED - DRUGS
    T1_IND = "IND"  # INDECENT EXPOSURE
    T1_INH = "INH"  # INHALANTS
    T1_INT = "INT"  # INTERFERENCE OF OFFICER DUTIES
    T1_IPO = "IPO"  # INTOXICANTS - POSSESSION
    T1_ISE = "ISE"  # INTOXICANTS - SELLING
    T1_ITO = "ITO"  # INTRODUCTION OF TOBACCO
    T1_IUS = "IUS"  # INTOXICANTS - USE
    T1_LAR = "LAR"  # LARCENY
    T1_LIT = "LIT"  # LITTERING
    T1_LRT = "LRT"  # LATE RETURNING
    T1_MUT = "MUT"  # MUTILATION
    T1_NID = "NID"  # NO TDOC CARD ON PERSON
    T1_NOC = "NOC"  # NO TDOC ON CLOTHING
    T1_OOP = "OOP"  # OUT OF PLACE
    T1_OUV = "OUV"  # OPERATING UNAUTHORIZED VEHICLE
    T1_PCT = "PCT"  # POSS/USE OF CELLULAR TELEPHONE
    T1_PDR = "PDR"  # POSITIVE DRUG SCREEN
    T1_PDW = "PDW"  # POSSESSION OF A DEADLY WEAPON
    T1_PFM = "PFM"  # POSS. FREE WORLD MONEY
    T1_PGA = "PGA"  # PARTICIPATE SEC THREAT GRP ACTIVITY
    T1_PGM = "PGM"  # POSS OF SECURITY THREAT GRP MATERIALS
    T1_PIN = "PIN"  # PENDING INVESTIGATION
    T1_PIR = "PIR"  # PARTICIPATING IN A RIOT
    T1_PPV = "PPV"  # POLICY VIOL. PERSONAL PROPERTY
    T1_PTO = "PTO"  # POSS/USE/INTRODUCTION/SELLING OF TOBACCO PRODUCTS-OFFENDER
    T1_RAA = "RAA"  # DRUG SCREEN-REFUSAL OF/OR ATTEMPT TO ALTER TEST
    T1_RAP = "RAP"  # RAPE
    T1_RCA = "RCA"  # REF CELL ASSIGNMENT
    T1_RDN = "RDN"  # REF TO PROVIDE DNA SPECIMEN
    T1_RDO = "RDO"  # REFUSE DIRECT ORDER
    T1_RDR = "RDR"  # REFUSAL OF A DRUG SCREEN
    T1_RIO = "RIO"  # RIOT
    T1_RPS = "RPS"  # REFSD TO ADEQ PARTICI - SAIU
    T1_RTP = "RTP"  # REF TO PARTICIPATE
    T1_SAA = "SAA"  # STRONG ARMED ACTIVITY
    T1_SAR = "SAR"  # STRONG-ARMED ROBBERY
    T1_SIP = "SIP"  # STAFF/INMATE PROVOCATION
    T1_SMK = "SMK"  # SMOKING IN A PROHIBITED AREA
    T1_SOS = "SOS"  # SOLICITATION OF STAFF
    T1_SXB = "SXB"  # SEXUAL BATTERY
    T1_SXH = "SXH"  # SEXUAL HARASSMENT
    T1_SXM = "SXM"  # SEXUAL MISCONDUCT
    T1_TAT = "TAT"  # TATTOO NOT RECRD AT DIAG INTAKE
    T1_TEL = "TEL"  # TELEPHONE PRIVILEGES ABUSE
    T1_TEM = "TEM"  # THREATENING EMPLOYEE
    T1_TFT = "TFT"  # RECEIVING TWO FOOD TRAYS
    T1_TOF = "TOF"  # THREATENING OFFENDER
    T1_TOS = "TOS"  # TOBACCO SELLING
    T1_TSD = "TSD"  # TAMPERING W/ SECURITY DEVICE/EQUIPMENT
    T1_UFT = "UFT"  # UNAUTHORIZED FINANCIAL OBLIGATIONS/TRANSACTION
    T1_ULO = "ULO"  # UNAUTHORIZED LOCATION
    T1_UNV = "UNV"  # UNAUTHORIZED VISITOR
    T1_VAN = "VAN"  # VANDALISM
    T1_VPR = "VPR"  # VIOL OF TDOC/INS POLICIES
    T1_VSL = "VSL"  # VIOL OF STATE LAW

    # T2: MiCase's new disciplinary code overhaul (2026-11-16 go-live), used only
    # by the v2 mapping.
    T2_ABSCOND = "101 - ABSCOND"
    T2_ARSON_MAJOR = "102 - ARSON - MAJOR"
    T2_ASSAULT_MAJOR = "103 - ASSAULT - MAJOR"
    T2_CONSPIRACY_TO_VIOLATE_STATE_OR_FEDERAL_LAW = (
        "104 - CONSPIRACY TO VIOLATE STATE OR FEDERAL LAW"
    )
    T2_DRUGS_POSSESSION_SELLING_OR_USE = "105 - DRUGS - POSSESSION, SELLING, OR USE"
    T2_ESCAPE = "106 - ESCAPE"
    T2_INDECENT_EXPOSURE = "109 - INDECENT EXPOSURE"
    T2_INTERFERENCE_WITH_OFFICER_DUTIES_MAJOR = (
        "110 - INTERFERENCE WITH OFFICER DUTIES - MAJOR"
    )
    T2_PARTICIPATING_IN_A_RIOT = "111 - PARTICIPATING IN A RIOT"
    T2_POSITIVE_DRUG_SCREEN = "112 - POSITIVE DRUG SCREEN"
    T2_CELLULAR_TELEPHONE_OR_MEDIA_DEVICE_POSSESSION = "113 - POSSESSION AND/OR USE OF A CELLULAR TELEPHONE, COMMUNICATION DEVICE, OR EXTERNAL MEDIA DEVICES"
    T2_POSSESSION_OF_A_DEADLY_WEAPON = "114 - POSSESSION OF A DEADLY WEAPON"
    T2_RAPE = "115 - RAPE"
    T2_REFUSAL_OR_ATTEMPT_TO_ALTER_A_DRUG_TEST = (
        "116 - REFUSAL OF/OR ATTEMPT TO ALTER A DRUG TEST"
    )
    T2_REFUSAL_TO_PARTICIPATE = "117 - REFUSAL TO PARTICIPATE"
    T2_REFUSAL_TO_PROVIDE_A_DNA_SPECIMEN = "118 - REFUSAL TO PROVIDE A DNA SPECIMEN"
    T2_SEXUAL_BATTERY = "119 - SEXUAL BATTERY"
    T2_TAMPERING_WITH_A_SECURITY_OR_LIFE_SAFETY_DEVICE = (
        "120 - TAMPERING WITH A SECURITY OR LIFE SAFETY DEVICE"
    )
    T2_VIOLATION_OF_STATE_OR_FEDERAL_LAW = "121 - VIOLATION OF STATE OR FEDERAL LAW"
    T2_ARSON_MINOR = "201 - ARSON - MINOR"
    T2_ASSAULT_MINOR = "202 - ASSAULT - MINOR"
    T2_ATTEMPTED_SUICIDE = "203 - ATTEMPTED SUICIDE"
    T2_BURGLARY = "204 - BURGLARY"
    T2_CREATING_A_DISTURBANCE = "205 - CREATING A DISTURBANCE"
    T2_DAMAGE_DESTRUCTION_OR_LOSS_OF_STATE_PROPERTY_MORE_THAN_100 = (
        "206 - DAMAGE, DESTRUCTION, OR LOSS OF STATE PROPERTY MORE THAN $100"
    )
    T2_DRUG_PARAPHERNALIA = "207 - DRUG PARAPHERNALIA"
    T2_EXTORTION = "208 - EXTORTION"
    T2_INTERFERENCE_WITH_OFFICER_DUTIES_MINOR = (
        "209 - INTERFERENCE WITH OFFICER DUTIES - MINOR"
    )
    T2_INTOXICANTS = "210 - INTOXICANTS"
    T2_MISUSE_OF_AUTHORIZED_MEDICATION = "211 - MISUSE OF AUTHORIZED MEDICATION"
    T2_PARTICIPATION_IN_STG_ACTIVITY = "212 - PARTICIPATION IN STG ACTIVITY"
    T2_REFUSAL_OF_A_DIRECT_ORDER = "213 - REFUSAL OF A DIRECT ORDER"
    T2_ROBBERY = "214 - ROBBERY"
    T2_SEXUAL_MISCONDUCT = "215 - SEXUAL MISCONDUCT"
    T2_SOLICITATION_OF_STAFF = "216 - SOLICITATION OF STAFF"
    T2_THREATENING_OTHERS = "217 - THREATENING OTHERS"
    T2_UNAUTHORIZED_USE_OF_A_COMPUTER_OR_NETWORK_SYSTEM = (
        "218 - UNAUTHORIZED USE OF A COMPUTER OR NETWORK SYSTEM"
    )
    T2_ABUSE_OF_TELEPHONE_PRIVILEGES = "301 - ABUSE OF TELEPHONE PRIVILEGES"
    T2_CONTRABAND = "302 - CONTRABAND"
    T2_DESTRUCTION_OF_PERSONAL_PROPERTY = "303 - DESTRUCTION OF PERSONAL PROPERTY"
    T2_DAMAGE_DESTRUCTION_OR_LOSS_OF_STATE_PROPERTY_LESS_THAN_100 = (
        "304 - DAMAGE, DESTRUCTION, OR LOSS OF STATE PROPERTY LESS THAN $100"
    )
    T2_DISRESPECT = "305 - DISRESPECT"
    T2_DRESS_CODE_VIOLATION = "306 - DRESS CODE VIOLATION"
    T2_FAILURE_TO_FOLLOW_SAFETY_AND_SANITATION_REGULATIONS = (
        "307 - FAILURE TO FOLLOW SAFETY AND SANITATION REGULATIONS"
    )
    T2_FAILURE_TO_REPORT_AS_SCHEDULED = "308 - FAILURE TO REPORT AS SCHEDULED"
    T2_FALSE_STATEMENTS_OR_ACTS = "309 - FALSE STATEMENTS OR ACTS"
    T2_FLOODING = "310 - FLOODING"
    T2_FURLOUGH_VIOLATION = "311 - FURLOUGH VIOLATION"
    T2_GAMBLING_OR_GAMING = "312 - GAMBLING OR GAMING"
    T2_INMATE_AND_VISITOR_MISCONDUCT = "313 - INMATE AND VISITOR MISCONDUCT"
    T2_LARCENY = "314 - LARCENY"
    T2_NO_TDOC_ID_CARD_ON_PERSON = "315 - NO TDOC ID CARD ON PERSON"
    T2_OUT_OF_PLACE = "316 - OUT OF PLACE"
    T2_PERSONAL_PROPERTY_VIOLATION = "317 - PERSONAL PROPERTY VIOLATION"
    T2_REFUSAL_OF_A_DIRECT_ORDER_MINOR = "318 - REFUSAL OF A DIRECT ORDER - MINOR"
    T2_SEXUAL_HARASSMENT = "319 - SEXUAL HARASSMENT"
    T2_MUTILATION_AND_TATTOOING = "320 - MUTILATION AND TATTOOING"
    T2_TOBACCO_AND_TOBACCO_PRODUCTS = "321 - TOBACCO AND TOBACCO PRODUCTS"
    T2_UNAUTHORIZED_FINANCIAL_OBLIGATIONS_OR_TRANSACTIONS = (
        "322 - UNAUTHORIZED FINANCIAL OBLIGATIONS OR TRANSACTIONS"
    )
    T2_VIOLATION_OF_TDOC_OR_INSTITUTIONAL_POLICIES = (
        "323 - VIOLATION OF TDOC OR INSTITUTIONAL POLICIES"
    )
    T2_HOMICIDE = "107 - HOMICIDE"
    T2_HOSTAGE_TAKING = "108 - HOSTAGE TAKING"

    @classmethod
    def from_raw_text(cls, raw_text: str) -> Optional["TnInfractionType"]:
        """Returns None if raw_text is empty (no rule violation attached yet), else the
        matching member. Raises ValueError if raw_text doesn't match any known code.
        """
        if not raw_text:
            return None
        return cls(raw_text)


# The infraction types TN's 2026 classification policy treats as violent. The policy
# counts an incident as violent only when it is also Class A.
CLASSIFICATION_2026_VIOLENT_INFRACTION_TYPES: frozenset[TnInfractionType] = frozenset(
    {
        TnInfractionType.T1_AOO,
        TnInfractionType.T1_AOS,
        TnInfractionType.T1_AOW,
        TnInfractionType.T1_ASJ,
        TnInfractionType.T1_ASK,
        TnInfractionType.T1_ASL,
        TnInfractionType.T1_ASM,
        TnInfractionType.T1_ASO,
        TnInfractionType.T1_ASW,
        TnInfractionType.T1_AVO,
        TnInfractionType.T1_HOM,
        TnInfractionType.T1_RAP,
        TnInfractionType.T1_SXB,
        TnInfractionType.T2_ASSAULT_MAJOR,
        TnInfractionType.T2_HOMICIDE,
        TnInfractionType.T2_HOSTAGE_TAKING,
        TnInfractionType.T2_RAPE,
        TnInfractionType.T2_SEXUAL_BATTERY,
    }
)

# Facilities participating in the 2026 classification (RCAF/DCAF) pilot, mapped
# to the date each facility switched over to the new classification scheme.
# CAFs at these facilities on or after their switchover date are managed by the
# front-end form (loopback) data and are handled by the RCAFandDCAFAssessments
# ingest view, so the legacy CAFScoreAssessment ingest view excludes them.
# TODO(#78869): Add additional facilities as we roll out.
CLASSIFICATION_2026_PILOT_FACILITY_START_DATES: dict[str, datetime.date] = {
    "BCCX": datetime.date(2026, 3, 1),
    "TCIX": datetime.date(2026, 3, 1),
    "RMSI": datetime.date(2026, 3, 1),
    "DJRC": datetime.date(2026, 6, 30),
    "SPND": datetime.date(2026, 6, 30),
    "TTCC": datetime.date(2026, 6, 30),
    "MCCX": datetime.date(2026, 7, 27),
    "NECX": datetime.date(2026, 7, 27),
    "SCCF": datetime.date(2026, 7, 27),
    "WTSP": datetime.date(2026, 8, 25),
    "MLRC": datetime.date(2026, 8, 25),
    "NWCX": datetime.date(2026, 8, 26),
    "HCCF": datetime.date(2026, 8, 27),
    "WCFA": datetime.date(2026, 8, 27),
}


def classification_2026_pilot_facility_start_dates_sql() -> str:
    """Returns a SQL subquery (usable as `({subquery}) alias`) that yields one
    row per classification 2026 pilot facility, with columns `facility` and
    `pilot_start_date`."""
    rows = ", ".join(
        f"STRUCT('{facility_id}' AS facility, "
        f"DATE '{start_date.isoformat()}' AS pilot_start_date)"
        for facility_id, start_date in CLASSIFICATION_2026_PILOT_FACILITY_START_DATES.items()
    )
    return f"SELECT * FROM UNNEST([{rows}])"
