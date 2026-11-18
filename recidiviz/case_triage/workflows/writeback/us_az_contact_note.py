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
"""US_AZ contact note writeback, which saves a case note in ACIS."""
import logging
import re
from enum import Enum
from typing import Literal

from pydantic import field_validator

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import (
    WritebackExecutorInterface,
    WritebackStatusTracker,
)
from recidiviz.case_triage.workflows.writeback.contact_note import (
    ContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.us_az_acis_client import (
    CASE_NOTE_MAX_LENGTH,
    UsAzAcisClient,
    UsAzAcisCredentials,
    UsAzAcisEnvironment,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.utils.secrets import get_required_secret
from recidiviz.utils.types import assert_type

PORTAL_USERNAME_SECRET = "workflows_us_az_adc_portal_username"  # nosec
PORTAL_PASSWORD_SECRET = "workflows_us_az_adc_portal_password"  # nosec
ACIS_TRAINING_USERNAME_SECRET = "workflows_us_az_acis_training_username"  # nosec
ACIS_TRAINING_PASSWORD_SECRET = "workflows_us_az_acis_training_password"  # nosec

AUTHOR_LINE_PREFIX = "\n\nEntered via Recidiviz"
# Characters reserved at the end of each case note for the author line, e.g.
# "\n\nEntered via Recidiviz by J. Smith".
AUTHOR_LINE_MAX_LENGTH = 100
NOTE_BODY_MAX_LENGTH = CASE_NOTE_MAX_LENGTH - AUTHOR_LINE_MAX_LENGTH

_NAME_WORD_START_REGEX = re.compile(r"\b\w")
_MC_PREFIX_REGEX = re.compile(r"\bMc(\w)")


class UsAzContactCode(Enum):
    """Contact codes on the ACIS Add Case Note page. Each value is the checkbox label
    exactly as ACIS shows it."""

    ATTEMPT = "Attempt"
    COLLATERAL = "Collateral"
    CONTRACTOR = "Contractor"
    EMAIL = "Email"
    EMPLOYMENT = "Employment"
    FACE_TO_FACE = "Face to Face"
    JAIL_COURT = "Jail/Court"
    MAIL = "Mail"
    OBSERVATION = "Observation"
    OFFENDER = "Offender"
    OFFICE = "Office"
    OTHER = "Other"
    PHONE = "Phone"
    RESIDENCE = "Residence"
    SCHOOL = "School"
    TEXT_MESSAGE = "Text Message"


class UsAzCaseNoteType(Enum):
    """Note types on the ACIS Add Case Note page. Each value is the dropdown label as
    ACIS shows it, with whitespace runs collapsed to one space."""

    ABSCONDER = "Absconder"
    ARREST = "Arrest"
    ASSESSMENT = "Assessment"
    AUDIT = "Audit"
    CASE_TRANSFER = "Case Transfer"
    CONTACT_VISIT = "Contact Visit"
    ELECTRONIC_MONITOR = "Electronic Monitor"
    EMPLOYMENT = "Employment"
    FAMILY_ISSUES = "Family Issues"
    FIELD_VISIT = "Field Visit"
    HEALTH_MEDICATION = "Health / Medication"
    ICOTS_PROGRESS = "ICOTS Progress"
    INITIAL_INTAKE = "Initial Intake"
    INTAKE_AUDIT = "Intake Audit"
    LATE_ENTRY = "Late Entry"
    LEGAL_ISSUE = "Legal Issue"
    NEXT_REPORT_DATE = "Next Report Date"
    OFFENDER_CONTACT = "Offender Contact"
    OFFICE_VISIT = "Office Visit"
    OTHER = "Other"
    POLICE_CONTACT = "Police Contact"
    PROGRAMMING = "Programming"
    RESIDENCE = "Residence"
    RESTITUTION = "Restitution"
    SANCTION = "Sanction"
    SEARCH = "Search"
    SIGNIFICANT_INCIDENT = "Significant Incident"
    SPONSOR = "Sponsor"
    STAFFING = "Staffing"
    STG = "STG"
    SUBSTANCE_ABUSE = "Substance Abuse"
    TRAVEL_PERMIT = "Travel Permit"
    URINALYSIS_TEST = "Urinalysis Test"
    VERBAL_REPRIMAND = "Verbal Reprimand"
    VICTIM = "Victim"
    VIOLATION = "Violation"
    WARRANT = "Warrant"


class UsAzContactNoteRequestData(ContactNoteRequestData):
    """Writeback request data for saving a case note in ACIS.

    For example, the frontend sends:

        {
            "stateCode": "US_AZ",
            "personExternalId": "123456",
            "personExternalIdType": "US_AZ_ADC_NUMBER",
            "staffId": "98765",
            "staffIdType": "US_AZ_PERSON_ID",
            "contactNoteDateTime": "2026-11-12T10:00:00",
            "contactCodes": ["Face to Face", "Residence"],
            "noteType": "Field Visit",
            "noteBody": "Met with client at home."
        }

    ACIS stamps a case note with the time it is saved and has no field for
    contactNoteDateTime, so the executor does not send it.

    The frontend does not send author_given_names or author_surname. The
    insert_contact_note route sets both from the caller's Auth0 token, replacing
    anything the request sent, and they travel with the request when it is queued.
    """

    state_code: Literal["US_AZ"] = StateCode.US_AZ.value
    person_external_id_type: Literal["US_AZ_ADC_NUMBER"]
    staff_id_type: Literal["US_AZ_PERSON_ID"]
    contact_codes: list[UsAzContactCode]
    note_type: UsAzCaseNoteType
    note_body: str
    # None until the insert_contact_note route sets it. An empty string means the
    # caller's token has no given name, or the caller is a Recidiviz user.
    author_given_names: str | None = None
    # None until the insert_contact_note route sets it. An empty string means the
    # caller's token has no surname, or the caller is a Recidiviz user.
    author_surname: str | None = None

    @field_validator("note_body")
    @classmethod
    def validate_note_body(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Note body must be non-empty.")
        if len(v) > NOTE_BODY_MAX_LENGTH:
            raise ValueError(
                f"Note body has {len(v)} characters; at most {NOTE_BODY_MAX_LENGTH} "
                f"are allowed, leaving room in ACIS's {CASE_NOTE_MAX_LENGTH}-character "
                f"limit for the author to be noted."
            )
        return v

    def with_author_name(
        self,
        *,
        is_recidiviz_user: bool,
        given_names: str | None,
        surname: str | None,
    ) -> "UsAzContactNoteRequestData":
        """Returns a copy of this request with its author name replaced by the
        caller's name from their Auth0 token, so the ACIS author line never comes
        from the request body. A missing name becomes an empty string. Recidiviz
        users are left unnamed, so a note never names Recidiviz staff.

        Args:
            is_recidiviz_user: Whether the caller is a Recidiviz user.
            given_names: The caller's given names from the token, or None if the
                roster has none.
            surname: The caller's surname from the token, or None if the roster
                has none.
        """
        if is_recidiviz_user:
            return self.model_copy(
                update={"author_given_names": "", "author_surname": ""}
            )
        return self.model_copy(
            update={
                "author_given_names": given_names or "",
                "author_surname": surname or "",
            }
        )


# TODO(#70781): Record status where the frontend reads it once the AZ case note modal
# defines that contract.
class UsAzContactNoteStatusTracker(WritebackStatusTracker):
    """Logs writeback status for US_AZ contact notes."""

    def set_status(self, status: ExternalSystemRequestStatus) -> None:
        logging.info("US_AZ ACIS case note writeback status: [%s]", status.value)


def name_in_title_case(name: str) -> str:
    """Returns name with each word capitalized when name is all capitals or all
    lowercase, e.g. "MCDONALD-O'BRIEN" becomes "McDonald-O'Brien". Returns a
    mixed-case name unchanged, since its casing may be deliberate, as in "DeLuca".
    Most AZ users' names are stored in all capitals."""
    if name not in (name.upper(), name.lower()):
        return name
    capitalized = _NAME_WORD_START_REGEX.sub(
        lambda match: match.group().upper(), name.lower()
    )
    return _MC_PREFIX_REGEX.sub(
        lambda match: f"Mc{match.group(1).upper()}", capitalized
    )


def author_line(*, given_names: str, surname: str) -> str:
    """Returns the line appended to each case note to credit the officer who asked
    for it, e.g. "\n\nEntered via Recidiviz by J. Smith". Without a surname the line
    names no one. Without a given name, the line uses only the officer's surname."""
    if not surname.strip():
        return AUTHOR_LINE_PREFIX
    first_initial = given_names.strip()[:1].upper()
    officer_surname = name_in_title_case(surname.strip())
    officer = (
        f"{first_initial}. {officer_surname}" if first_initial else officer_surname
    )
    return f"{AUTHOR_LINE_PREFIX} by {officer}"


class UsAzContactNoteWritebackExecutor(
    WritebackExecutorInterface[UsAzContactNoteRequestData]
):
    """Writeback implementation for saving a case note in ACIS.

    ACIS credits every note to the shared account the executor logs in with, so the
    executor appends a line naming the officer, e.g. "Entered via Recidiviz by
    J. Smith", built from the request's author_given_names and author_surname.

    Every note goes to ACIS Training for whatever person the request names, until
    ADCRR approves writes to ACIS production.

    One thing to expect while this points at Training instead of Production: ACIS
    Training is a copy of production taken at some unknown point. Anyone added since
    that copy won't be in Training, and the save will fail at the search step with a
    UsAzAcisError saying the ADC number may not exist in this ACIS environment.
    """

    # TODO(MM-743): Use a service account and write to ACIS production for the requested
    # person once ADCRR approves production writes.
    def execute(self) -> None:
        self._build_client().insert_case_note(
            adc_number=self.request.person_external_id,
            contact_code_labels=[code.value for code in self.request.contact_codes],
            note_type_label=self.request.note_type.value,
            note_body=self.request.note_body + self._author_line(),
        )

    def check(self) -> None:
        """Runs every step of execute except clicking Save in ACIS, so nothing is
        written. Raises if any step fails or ACIS lacks a requested label."""
        self._build_client().check_case_note(
            adc_number=self.request.person_external_id,
            contact_code_labels=[code.value for code in self.request.contact_codes],
            note_type_label=self.request.note_type.value,
            note_body=self.request.note_body + self._author_line(),
        )

    @staticmethod
    def _build_client() -> UsAzAcisClient:
        """Returns a client for ACIS Training, with credentials from Secret
        Manager."""
        return UsAzAcisClient(
            environment=UsAzAcisEnvironment.TRAINING,
            credentials=UsAzAcisCredentials(
                portal_username=get_required_secret(PORTAL_USERNAME_SECRET),
                portal_password=get_required_secret(PORTAL_PASSWORD_SECRET),
                acis_username=get_required_secret(ACIS_TRAINING_USERNAME_SECRET),
                acis_password=get_required_secret(ACIS_TRAINING_PASSWORD_SECRET),
            ),
        )

    def _author_line(self) -> str:
        """Returns the author line for the officer named in the request."""
        return author_line(
            given_names=assert_type(self.request.author_given_names, str),
            surname=assert_type(self.request.author_surname, str),
        )

    def create_status_tracker(self) -> UsAzContactNoteStatusTracker:
        return UsAzContactNoteStatusTracker()

    @property
    def operation_action_description(self) -> str:
        return "Inserting case note into ACIS"
