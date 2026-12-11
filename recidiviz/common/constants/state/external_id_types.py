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

"""Strings representing different types of external ids ingested by our system.

At present, these are for cataloging the kinds of ids ingested into both the
StatePersonExternalId and StateStaffExternalId entities. In this context, the id types
represent the source that actually creates the id in the real world.
"""

from typing import Final

# External ID types used by StatePersonExternalId and/or StateStaffExternalId


# US_AR
US_AR_OFFENDERID: Final = "US_AR_OFFENDERID"
US_AR_PARTYID: Final = "US_AR_PARTYID"
US_AR_ADCNUMBER: Final = "US_AR_ADCNUMBER"


# US_AZ
# AZ Person ID Number (not necessarily resident or client)
US_AZ_PERSON_ID: Final = "US_AZ_PERSON_ID"
# AZ ADC Number - only residents and clients, used by AZ internally
US_AZ_ADC_NUMBER: Final = "US_AZ_ADC_NUMBER"


# US_CA
# CA Offender Number
US_CA_DOC: Final = "US_CA_DOC"
# CA CDC Number
US_CA_CDCNO: Final = "US_CA_CDCNO"
# CA Staff Badge Number
US_CA_BADGE_NO: Final = "US_CA_BADGE_NO"
# CA Staff Email
US_CA_STAFF_EMAIL: Final = "US_CA_STAFF_EMAIL"


# US_CO
# OffenderId - primary JII ID for EOMIS system
US_CO_OFFENDERID: Final = "US_CO_OFFENDERID"
# Legacy ID - primarily used within the Informix system
US_CO_ADCNUMBER: Final = "US_CO_ADCNUMBER"
# Badge number for CO staff
US_CO_DOC_BADGE_NUMBER: Final = "US_CO_DOC_BADGE_NUMBER"
# Eomis User ID for staff
US_CO_USER_ID: Final = "US_CO_USER_ID"
# Eomis staff user serial number, the value recorded in STAFFLASTUPDATE columns
US_CO_STAFF_SERIAL_NUMBER: Final = "US_CO_STAFF_SERIAL_NUMBER"
# Database key for users and organizations in the eomis system
US_CO_PARTYID: Final = "US_CO_PARTYID"

# US_IA
# Anonymized person-ID that maps to the ID from Iowa's public data tables
US_IA_IGOV_DEIDENTIFIED: Final = "US_IA_IGOV_DEIDENTIFIED"
# Unique person identifier
US_IA_OFFENDERCD: Final = "US_IA_OFFENDERCD"
# Unique staff identifier
US_IA_STAFFID: Final = "US_IA_STAFFID"


# US_ID / US_IX
US_ID_DOC: Final = "US_ID_DOC"
# TODO(#10703): Remove US_IX once Atlas is merged into US_ID
US_IX_DOC: Final = "US_IX_DOC"
# Identifier for the type of state staff id provided by the Atlas system (EmployerId)
US_IX_EMPLOYEE: Final = "US_IX_EMPLOYEE"
# Identifier for the type of state staff id provided by the legacy CIS system (empl_cd)
US_IX_CIS_EMPL_CD: Final = "US_IX_CIS_EMPL_CD"
# Identifier for StaffId which is common across the Atlas system and the legacy CIS system
US_IX_STAFF_ID: Final = "US_IX_STAFF_ID"
# IX Staff Email
US_IX_STAFF_EMAIL: Final = "US_IX_STAFF_EMAIL"


# US_MA
# DOC's internal tracking number. Individuals may receive different numbers based on varying scenarios: subsequent incarcerations, serving consecutive sentences, transitioning from M/F facility to F/M, awaiting trial THEN being sentenced among a few.
US_MA_COMMIT_NO: Final = "US_MA_COMMIT_NO"


# US_ME
US_ME_DOC: Final = "US_ME_DOC"
# Identifier for the type of state staff id provided by the ME system
US_ME_EMPLOYEE: Final = "US_ME_EMPLOYEE"
# Employee email ID
US_ME_EMPLOYEE_EMAIL: Final = "US_ME_EMPLOYEE_EMAIL"


# US_MI
# MI Offender Number
US_MI_DOC: Final = "US_MI_DOC"
# MI Offender ID
US_MI_DOC_ID: Final = "US_MI_DOC_ID"
# MI Offender Booking
US_MI_DOC_BOOK: Final = "US_MI_DOC_BOOK"
# Identifier for the type of state staff id provided by the MI COMPAS system
US_MI_COMPAS_USER: Final = "US_MI_COMPAS_USER"
# Identifier for the type of state staff id provided by the MI OMNI system
US_MI_OMNI_USER: Final = "US_MI_OMNI_USER"
# Identifier for the type of state staff id provided by the MI COMS system
US_MI_COMS_USER: Final = "US_MI_COMS_USER"


# US_MO
US_MO_DOC: Final = "US_MO_DOC"
US_MO_SID: Final = "US_MO_SID"
US_MO_FBI: Final = "US_MO_FBI"
US_MO_OLN: Final = "US_MO_OLN"
# Identifier for the type of state staff id provided by the MO system
US_MO_STAFF_BADGE_NUMBER: Final = "US_MO_STAFF_BADGE_NUMBER"


# US_NC
# NC OPUS Number
US_NC_OPUS: Final = "US_NC_OPUS"
# NC Staff ID Number
US_NC_STAFF: Final = "US_NC_STAFF"


# US_ND
# ND Elite ID - tracks someone across all incarceration stays
US_ND_ELITE: Final = "US_ND_ELITE"
# ND Booking ID - tracks someone across incarceration stays that are related to
# the same sentence. A person may be associated with more than one Booking ID.
US_ND_ELITE_BOOKING: Final = "US_ND_ELITE_BOOKING"
# ND State ID
US_ND_SID: Final = "US_ND_SID"
# ND Supervision Officer ID - tracks employees of ND P&P
US_ND_DOCSTARS_OFFICER: Final = "US_ND_DOCSTARS_OFFICER"
# ND Emails of DOCSTAR IDs
US_ND_DOCSTARS_EMAIL: Final = "US_ND_DOCSTARS_EMAIL"
# ND Elite Employee ID - tracks employees who work in facilities
US_ND_ELITE_OFFICER: Final = "US_ND_ELITE_OFFICER"


# US_NE
# Unique identifier, a person gets a new ID everytime they reenter the system
US_NE_ID_NBR: Final = "US_NE_ID_NBR"
# Parole Officer IDs
US_NE_PAROLE_STAFF_ID: Final = "US_NE_PAROLE_STAFF_ID"
# NE STAFF EMAIL
US_NE_STAFF_EMAIL: Final = "US_NE_STAFF_EMAIL"

# US_NV
# NDOC person ID (sysoffenders.OFFENDERID), shared by all of a person's bookings
US_NV_OFFENDERID: Final = "US_NV_OFFENDERID"
# NDOC person ID that NDOC staff see and use (sysoffenders.OFFENDERIDDISPLAY, with its
# leading zeros removed). It is the same as US_NV_OFFENDERID for most people, but not
# for everyone.
US_NV_OFFENDERIDDISPLAY: Final = "US_NV_OFFENDERIDDISPLAY"


# US_NY
# NY State ID
US_NY_SID: Final = "US_NY_SID"


# US_NYC
# NYC DOC ID
US_NYC_NYSID: Final = "US_NYC_NYSID"
# NYC Booking ID
US_NYC_BOOKCASENUMBER: Final = "US_NYC_BOOKCASENUMBER"

# US_OR
# OR ID_NUMBER
US_OR_ID: Final = "US_OR_ID"
# RECORD_KEY linking tables, each person should only have one doc and id number
US_OR_RECORD_KEY: Final = "US_OR_RECORD_KEY"
# CASELOAD, each staff member is assigned a CASELOAD
US_OR_CASELOAD: Final = "US_OR_CASELOAD"


# US_PA
# PA Control Number - tracks someone across all incarceration stays (theoretically)
US_PA_CONT: Final = "US_PA_CONT"
# PA Parole Number - tracks someone across all supervision terms (theoretically)
US_PA_PBPP: Final = "US_PA_PBPP"
# PA Inmate Number - associated with a single contiguous incarceration stay
US_PA_INMATE: Final = "US_PA_INMATE"
# PA PBPP Employee Number - tracks employees of PBPP by employee number
US_PA_PBPP_EMPLOYEE_NUM: Final = "US_PA_PBPP_EMPLOYEE_NUM"
# PA PBPP PosNo - tracks employees of PBPP by PosNo + last name
US_PA_PBPP_POSNO: Final = "US_PA_PBPP_POSNO"


# US_TN
US_TN_DOC: Final = "US_TN_DOC"
# Identifier for the type of state staff id provided by the TN system
US_TN_STAFF_TOMIS: Final = "US_TN_STAFF_TOMIS"
# Email identifier
US_TN_STAFF_EMAIL: Final = "US_TN_STAFF_EMAIL"
# MiCase/TOMIS 2.0 PERSON_ID *should* be stable across incarceration episodes (IN_EPISODE/DOC_ID)
US_TN_PERSON_ID: Final = "US_TN_PERSON_ID"
# MiCase/TOMIS 2.0 Staff USERID is the PK for the MEA_PROFILES table and is also the staff's
# matching entry in the PERSON table
US_TN_STAFF_USERID: Final = "US_TN_STAFF_USERID"


# US_TX
# TX person TDCJ number, could be assigned many to a single person
US_TX_TDCJ: Final = "US_TX_TDCJ"
# TX person SID number, assigned only once
US_TX_SID: Final = "US_TX_SID"
# TX officer email
US_TX_EMAIL: Final = "US_TX_EMAIL"
# Identifier for the type of state staff id provided by the TDCJ
US_TX_STAFF_ID: Final = "US_TX_STAFF_ID"


# US_UT
# UT DOC ID
US_UT_DOC: Final = "US_UT_DOC"
# UT DOC Staff ID
US_UT_USR_ID: Final = "US_UT_USR_ID"


# US_OZ - TESTING ONLY
# OZ ID types
US_OZ_VFDS: Final = "US_OZ_VFDS"
US_OZ_INTERNDS: Final = "US_OZ_INTERNDS"
US_OZ_ND: Final = "US_OZ_ND"
US_OZ_GLOFS: Final = "US_OZ_GLOFS"
US_OZ_EG: Final = "US_OZ_EG"
US_OZ_AGEID_STAFF_ID: Final = "US_OZ_AGEID_STAFF_ID"
US_OZ_AGEID_USER_ID: Final = "US_OZ_AGEID_USER_ID"
US_OZ_LOTR_ID: Final = "US_OZ_LOTR_ID"
US_OZ_SM: Final = "US_OZ_SM"
US_OZ_HG_ID: Final = "US_OZ_HG_ID"
US_OZ_EGT: Final = "US_OZ_EGT"
US_OZ_LDS: Final = "US_OZ_LDS"
US_OZ_KDS_PERSON_ID: Final = "US_OZ_KDS_PERSON_ID"
US_OZ_IDENTITY_PERSON_ID: Final = "US_OZ_IDENTITY_PERSON_ID"
US_OZ_IDENTITY_STAFF_ID: Final = "US_OZ_IDENTITY_STAFF_ID"
US_OZ_IDENTITY_BADGE_ID: Final = "US_OZ_IDENTITY_BADGE_ID"
US_OZ_SOSO_PERSON_ID: Final = "US_OZ_SOSO_PERSON_ID"
US_OZ_HW_PERSON_ID: Final = "US_OZ_HW_PERSON_ID"
