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
"""US_CO contact note writeback, which saves a Supervision Contact in eOMIS."""
import datetime
import logging
from typing import Annotated, Literal, Union
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Discriminator, field_validator
from pydantic.alias_generators import to_camel

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import (
    WritebackExecutorInterface,
    WritebackStatusTracker,
)
from recidiviz.case_triage.workflows.writeback.contact_note import (
    AUTHOR_LINE_MAX_LENGTH,
    ContactNoteRequestData,
    author_line,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_code_subextension import (
    EOMIS_CODE_TEXT_INPUT_MAX_LENGTH,
    UsCoContactCodeSubextension,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteFailureCategory,
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_contact_client import (
    UsCoEomisContactClient,
    UsCoSupervisionContactForm,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_text_formatting import (
    format_plain_text,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
)
from recidiviz.cloud_storage.gcs_file_system import GCSFileSystem
from recidiviz.cloud_storage.gcsfs_factory import GcsfsFactory
from recidiviz.common.constants.states import StateCode
from recidiviz.eomis.credentials import SERVICE_ACCOUNT, resolve_eomis_credentials
from recidiviz.eomis.kill_switch import pause_flow, raise_if_flow_paused, resume_command
from recidiviz.eomis.us_co.constants import (
    CO_CONTACT_NOTE_FLOW_KEY,
    PROD_BASE_URL,
    TEST_BASE_URL,
)
from recidiviz.utils import metadata
from recidiviz.utils.environment import in_gcp_production
from recidiviz.utils.types import assert_type

# eOMIS records contact dates and times in Colorado local time.
US_CO_TIME_ZONE = ZoneInfo("America/Denver")

# Longest Supervision Contact comment Recidiviz will post. eOMIS saved a comment of
# over 3 million characters in training, so this cap keeps requests to eOMIS a
# reasonable size rather than matching an eOMIS limit.
# TODO(CO-1000): Agree on a realistic limit with the meetings team.
MAX_EOMIS_COMMENT_CHARS = 10000
MAX_NOTE_BODY_CHARS = MAX_EOMIS_COMMENT_CHARS - AUTHOR_LINE_MAX_LENGTH

# Longest text Recidiviz will post in a contact code's rich-text field (Interview
# Notes, Brief Summary or Reason). Like MAX_EOMIS_COMMENT_CHARS, it keeps requests
# to eOMIS a reasonable size rather than matching an eOMIS limit.
# TODO(CO-1000): Agree on a realistic limit with the meetings team.
MAX_CONTACT_CODE_RICH_TEXT_CHARS = 1000

# Longest contact duration eOMIS accepts, since its duration field holds three digits.
MAX_CONTACT_DURATION_MINUTES = 999

# The eOMIS account the executor logs in as.
# TODO(CO-1002): Switch to CDOC's separate contact notes writeback account once
# CDOC provisions it.
US_CO_CONTACT_NOTE_EOMIS_ACCOUNT = SERVICE_ACCOUNT


# Contact code request data accepts camelCase and snake_case field names like
# WritebackRequestData. Unlike the request itself, it rejects keys it doesn't
# recognize. Without that, pydantic would drop a misspelled optional field such
# as "Reason" and fill in None, so the contact would save in eOMIS without the
# officer's text and nothing would report an error. A misspelled required field
# already fails, because pydantic reports it as missing.
_CONTACT_CODE_MODEL_CONFIG = ConfigDict(
    alias_generator=to_camel, populate_by_name=True, frozen=True, extra="forbid"
)


def _validate_code_text_input(*, value: str | None, label: str) -> str | None:
    """Returns value, or None if it is blank once format_plain_text transliterates
    it. The eOMIS client sends an empty string for a blank field and for an omitted
    one alike, so treating blank as omitted changes nothing in eOMIS. Raises ValueError, naming label and the length but never the text, if the
    transliterated value is longer than the maxlength eOMIS sets on the input. The
    length is measured as posted because that maxlength applies to the posted
    text."""
    if value is None:
        return None
    formatted_length = len(format_plain_text(value))
    if not formatted_length:
        return None
    if formatted_length > EOMIS_CODE_TEXT_INPUT_MAX_LENGTH:
        raise ValueError(
            f"{label} has [{formatted_length}] characters; eOMIS allows at most "
            f"[{EOMIS_CODE_TEXT_INPUT_MAX_LENGTH}]."
        )
    return value


def _validate_code_rich_text(*, value: str | None, label: str) -> str | None:
    """Returns value, or None if it is blank. The eOMIS client sends an empty string
    for a blank field and for an omitted one alike, so treating blank as omitted
    changes nothing in eOMIS. Raises ValueError, naming label and the length but
    never the text, if value as the officer wrote it is longer than
    MAX_CONTACT_CODE_RICH_TEXT_CHARS, which is not an eOMIS limit."""
    if value is None or not value.strip():
        return None
    if len(value) > MAX_CONTACT_CODE_RICH_TEXT_CHARS:
        raise ValueError(
            f"{label} has [{len(value)}] characters; at most "
            f"[{MAX_CONTACT_CODE_RICH_TEXT_CHARS}] are allowed."
        )
    return value


class UsCoEmploymentVerificationRequestData(BaseModel):
    """Contact code 043 (Employment Verification) in a contact note request, such
    as {"code": "043", "verificationType": "6", "employerName": "Acme Diner"}.
    Both fields may be omitted."""

    model_config = _CONTACT_CODE_MODEL_CONFIG

    code: Literal["043"]
    verification_type: UsCoEmploymentVerificationType | None = None
    employer_name: str | None = None

    @field_validator("verification_type", mode="before")
    @classmethod
    def validate_verification_type(cls, v: object) -> object:
        """Returns None for an empty string, which a select left blank sends."""
        return None if v == "" else v

    @field_validator("employer_name")
    @classmethod
    def validate_employer_name(cls, v: str | None) -> str | None:
        return _validate_code_text_input(value=v, label="Employer name")

    def to_subextension(self) -> UsCoContactCodeSubextension:
        """Returns the fields the eOMIS client posts for this code."""
        return UsCoContactCodeSubextension.employment_verification(
            verification_type=self.verification_type,
            employer_name=self.employer_name,
        )


class UsCoMotivationalInterviewRequestData(BaseModel):
    """Contact code 301 (Motivational Interview) in a contact note request, such
    as {"code": "301", "interviewNotes": "Discussed goals."}. interviewNotes may
    be omitted."""

    model_config = _CONTACT_CODE_MODEL_CONFIG

    code: Literal["301"]
    interview_notes: str | None = None

    @field_validator("interview_notes")
    @classmethod
    def validate_interview_notes(cls, v: str | None) -> str | None:
        return _validate_code_rich_text(value=v, label="Interview notes")

    def to_subextension(self) -> UsCoContactCodeSubextension:
        """Returns the fields the eOMIS client posts for this code."""
        return UsCoContactCodeSubextension.motivational_interview(
            interview_notes=self.interview_notes
        )


class UsCoVerbalReviewOfRulesRequestData(BaseModel):
    """Contact code 101 (Verbal Review of Rules) in a contact note request, such
    as {"code": "101", "briefSummary": "Reviewed curfew."}. briefSummary may be
    omitted."""

    model_config = _CONTACT_CODE_MODEL_CONFIG

    code: Literal["101"]
    brief_summary: str | None = None

    @field_validator("brief_summary")
    @classmethod
    def validate_brief_summary(cls, v: str | None) -> str | None:
        return _validate_code_rich_text(value=v, label="Brief summary")

    def to_subextension(self) -> UsCoContactCodeSubextension:
        """Returns the fields the eOMIS client posts for this code."""
        return UsCoContactCodeSubextension.verbal_review_of_rules(
            brief_summary=self.brief_summary
        )


class UsCoDirectiveLawfulOrderRequestData(BaseModel):
    """Contact code 035 (Directive/Lawful Order) in a contact note request, such
    as {"code": "035", "dateServed": "2026-12-10", "reason": "Report weekly."}.
    dateServed is required, as eOMIS requires it; reason may be omitted."""

    model_config = _CONTACT_CODE_MODEL_CONFIG

    code: Literal["035"]
    date_served: datetime.date
    reason: str | None = None

    @field_validator("date_served", mode="before")
    @classmethod
    def validate_date_served(cls, v: object) -> datetime.date:
        """Returns v parsed as an ISO date, such as "2026-12-10", or v itself if it
        is already a date. Raises ValueError for anything else, including a number
        or a string of digits, which pydantic would otherwise read as a Unix
        timestamp, so "0" would become 1970-01-01."""
        if isinstance(v, datetime.date) and not isinstance(v, datetime.datetime):
            return v
        if not isinstance(v, str):
            raise ValueError(
                f"Date served must be an ISO date string such as 2026-12-10, not "
                f"[{type(v).__name__}]."
            )
        try:
            return datetime.date.fromisoformat(v)
        except ValueError as e:
            raise ValueError(
                "Date served must be an ISO date such as 2026-12-10."
            ) from e

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, v: str | None) -> str | None:
        return _validate_code_rich_text(value=v, label="Reason")

    def to_subextension(self) -> UsCoContactCodeSubextension:
        """Returns the fields the eOMIS client posts for this code."""
        return UsCoContactCodeSubextension.directive_lawful_order(
            date_served=self.date_served, reason=self.reason
        )


class UsCoEquipmentRequestData(BaseModel):
    """Contact code 008 (Equipment) in a contact note request, such as
    {"code": "008", "status": "002", "location": "Office"}. status is required,
    as eOMIS requires it; location may be omitted."""

    model_config = _CONTACT_CODE_MODEL_CONFIG

    code: Literal["008"]
    status: UsCoEquipmentStatus
    location: str | None = None

    @field_validator("location")
    @classmethod
    def validate_location(cls, v: str | None) -> str | None:
        return _validate_code_text_input(value=v, label="Location")

    def to_subextension(self) -> UsCoContactCodeSubextension:
        """Returns the fields the eOMIS client posts for this code."""
        return UsCoContactCodeSubextension.equipment(
            status=self.status, location=self.location
        )


# One entry of a contact note request's contactCodes, chosen by its code.
UsCoContactCodeRequestData = Annotated[
    Union[
        UsCoEmploymentVerificationRequestData,
        UsCoMotivationalInterviewRequestData,
        UsCoVerbalReviewOfRulesRequestData,
        UsCoDirectiveLawfulOrderRequestData,
        UsCoEquipmentRequestData,
    ],
    Discriminator("code"),
]


class UsCoContactNoteRequestData(ContactNoteRequestData):
    """Writeback request data for saving a Supervision Contact in eOMIS.

    For example, the frontend sends:

        {
            "stateCode": "US_CO",
            "personExternalId": "123456",
            "personExternalIdType": "US_CO_OFFENDERID",
            "staffId": "54321",
            "staffIdType": "US_CO_PARTYID",
            "contactNoteDateTime": "2026-11-12T10:00:00",
            "contactLocation": "OV2",
            "contactMethod": "2",
            "contactOffice": "100000001",
            "contactDurationMinutes": 30,
            "employmentStatus": "A",
            "noteBody": "Met with client at the office.",
            "contactCodes": [
                {"code": "043", "verificationType": "6", "employerName": "Acme Diner"},
                {"code": "301", "interviewNotes": "Discussed goals for next month."},
                {"code": "101", "briefSummary": "Reviewed curfew and travel rules."},
                {"code": "035", "dateServed": "2026-12-10", "reason": "Report weekly."},
                {"code": "008", "status": "002", "location": "Office"}
            ]
        }

    staffId is the officer's eOMIS PARTYID, which the executor posts as Contact
    Staff, so it must be numeric for every caller. The insert_contact_note route
    rejects Recidiviz users in production. In staging, a Recidiviz user sends the
    PARTYID of the officer they are impersonating.
    contactNoteDateTime may carry a UTC offset, as in "2026-11-12T17:00:00Z",
    and the model converts it to Colorado local time. A time with no offset is
    already Colorado local time. employmentStatus may be omitted.

    contactCodes lists the eOMIS contact codes to add, in the order eOMIS adds
    them, each at most once. It may be empty or omitted. Each code's free-text
    fields are posted apart from noteBody.

    The frontend does not send author_given_names or author_surname. The
    insert_contact_note route sets both from the caller's Auth0 token, replacing
    anything the request sent, and they travel with the request when it is queued.
    """

    state_code: Literal["US_CO"] = StateCode.US_CO.value
    person_external_id_type: Literal["US_CO_OFFENDERID"]
    staff_id_type: Literal["US_CO_PARTYID"]
    # TODO(CO-1029): Accept a Number of Others Present above 0, along with the Others
    # Present fields (2nd staff, relative, and so on) that eOMIS checks it against.
    contact_location: UsCoContactLocation
    contact_method: UsCoContactMethod
    # eOMIS organization ID (PARTYID) of the office the officer picked in the
    # meeting modal. eOMIS rejects an office its Office select doesn't offer.
    contact_office: str
    contact_duration_minutes: int
    employment_status: UsCoEmploymentStatus | None = None
    note_body: str
    # None until the insert_contact_note route sets it. An empty string means the
    # caller's token has no given name, or the caller is a Recidiviz user.
    author_given_names: str | None = None
    # None until the insert_contact_note route sets it. An empty string means the
    # caller's token has no surname, or the caller is a Recidiviz user.
    author_surname: str | None = None
    contact_codes: list[UsCoContactCodeRequestData] = []

    @field_validator("person_external_id")
    @classmethod
    def validate_person_external_id(cls, v: str) -> str:
        if not (v.isascii() and v.isdigit()):
            raise ValueError("Person external ID must be a numeric OFFENDERID.")
        return v

    @field_validator("staff_id")
    @classmethod
    def validate_staff_id(cls, v: str) -> str:
        if not (v.isascii() and v.isdigit()):
            raise ValueError("Staff ID must be a numeric eOMIS PARTYID.")
        return v

    @field_validator("contact_note_date_time")
    @classmethod
    def validate_and_convert_contact_note_date_time(
        cls, v: datetime.datetime
    ) -> datetime.datetime:
        """Returns the contact time as Colorado local time with no offset and no
        fraction of a second. A time with an offset is converted, so
        2026-01-15T16:30:00Z becomes 2026-01-15T09:30:00. eOMIS records contact
        times to the second, so 10:00:00.250 becomes 10:00:00, the time eOMIS
        saves the contact under and every retry looks for. The model stores no
        offset, so the time reads back unchanged when a queued request is parsed
        again.

        Because eOMIS stores no offset, the hour Colorado clocks repeat when
        daylight saving time ends maps to one local hour: 2026-11-01T07:50:00Z
        (MDT) and 2026-11-01T08:50:00Z (MST) both become 2026-11-01T01:50:00."""
        colorado_time = (
            v
            if v.tzinfo is None
            else v.astimezone(US_CO_TIME_ZONE).replace(tzinfo=None)
        )
        return colorado_time.replace(microsecond=0)

    @field_validator("contact_office")
    @classmethod
    def validate_contact_office(cls, v: str) -> str:
        if not (v.isascii() and v.isdigit()):
            raise ValueError(
                "Contact office must be a numeric eOMIS organization ID (PARTYID)."
            )
        return v

    @field_validator("contact_duration_minutes")
    @classmethod
    def validate_contact_duration_minutes(cls, v: int) -> int:
        if not 1 <= v <= MAX_CONTACT_DURATION_MINUTES:
            raise ValueError(
                f"Contact duration must be between 1 and "
                f"[{MAX_CONTACT_DURATION_MINUTES}] minutes; got [{v}]."
            )
        return v

    @field_validator("note_body")
    @classmethod
    def validate_note_body(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Note body must be non-empty.")
        if len(v) > MAX_NOTE_BODY_CHARS:
            raise ValueError(
                f"Note body has [{len(v)}] characters; at most "
                f"[{MAX_NOTE_BODY_CHARS}] are allowed, leaving room in the eOMIS "
                f"comment, which Recidiviz caps at [{MAX_EOMIS_COMMENT_CHARS}] "
                f"characters, for the officer to be credited."
            )
        return v

    @field_validator("contact_codes")
    @classmethod
    def validate_contact_codes(
        cls, v: list[UsCoContactCodeRequestData]
    ) -> list[UsCoContactCodeRequestData]:
        codes = [contact_code.code for contact_code in v]
        repeated = sorted({code for code in codes if codes.count(code) > 1})
        if repeated:
            raise ValueError(f"Contact codes {repeated} appear more than once.")
        return v

    def with_author_name(
        self,
        *,
        is_recidiviz_user: bool,
        given_names: str | None,
        surname: str | None,
    ) -> "UsCoContactNoteRequestData":
        """Returns a copy of this request with its author name replaced by the
        caller's name from their Auth0 token, so the attribution line never comes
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


# TODO(#70781): Record status where the frontend reads it once the CO meeting modal
# defines that contract.
class UsCoContactNoteStatusTracker(WritebackStatusTracker):
    """Logs writeback status for US_CO contact notes."""

    def set_status(self, status: ExternalSystemRequestStatus) -> None:
        logging.info("US_CO eOMIS contact note writeback status: [%s]", status.value)


def build_contact_form(
    request: UsCoContactNoteRequestData,
) -> UsCoSupervisionContactForm:
    """Returns the Supervision Contact form the executor posts for request: the
    requested office, officer and contact details, the note with its author line,
    and the contact codes. The insert_contact_note route sets the author name
    before the request reaches the executor."""
    return UsCoSupervisionContactForm.build(
        contact_date_time=request.contact_note_date_time,
        contact_office_party_id=request.contact_office,
        contact_staff_party_id=request.staff_id,
        contact_location=request.contact_location,
        contact_method=request.contact_method,
        contact_duration_minutes=request.contact_duration_minutes,
        employment_status=request.employment_status,
        note_body=request.note_body,
        author_line=author_line(
            given_names=assert_type(request.author_given_names, str),
            surname=assert_type(request.author_surname, str),
        ),
        contact_codes=[
            contact_code.to_subextension() for contact_code in request.contact_codes
        ],
    )


class UsCoContactNoteWritebackExecutor(
    WritebackExecutorInterface[UsCoContactNoteRequestData]
):
    """Writeback executor that saves a contact note as a Supervision Contact in
    Colorado's eOMIS, logged in as the CDOC service account.

    Staging writes every note to eOMIS training, for whatever person and officer
    the request names. Production refuses every note until we launch contact notes
    in CO. eOMIS training is a copy of production taken at some point, so a person
    added since that copy isn't in training, and the write fails at the
    SELECT_OFFENDER step.

    eOMIS credits the contact to the officer named as Contact Staff, and the note
    ends with a line naming the officer who asked for it, e.g. "Entered via
    Recidiviz by J. Smith".
    """

    @classmethod
    def for_request(
        cls, request: UsCoContactNoteRequestData
    ) -> "UsCoContactNoteWritebackExecutor":
        return cls(request)

    def execute(self) -> None:
        """Saves the note in eOMIS. Raises UsCoContactNoteWritebackError for each
        failure the client can name."""
        fs = GcsfsFactory.build()
        project_id = metadata.project_id()
        raise_if_flow_paused(
            fs=fs, project_id=project_id, flow_name=CO_CONTACT_NOTE_FLOW_KEY
        )

        # TODO(CO-1001): Remove this check when we launch contact notes in CO.
        if in_gcp_production():
            raise RuntimeError(
                "Refusing to write a US_CO contact note from production. Contact "
                "notes are written only from staging, to eOMIS training, until we "
                "launch contact notes in CO."
            )

        form = build_contact_form(self.request)
        client = UsCoEomisContactClient(
            base_url=PROD_BASE_URL if in_gcp_production() else TEST_BASE_URL,
            credentials=resolve_eomis_credentials(
                StateCode.US_CO,
                username_override=None,
                password_override=None,
                account=US_CO_CONTACT_NOTE_EOMIS_ACCOUNT,
            ),
        )
        try:
            with client.offender_session(offender_id=self.request.person_external_id):
                client.add_contact(form)
        except UsCoContactNoteWritebackError as e:
            if e.category is UsCoContactNoteFailureCategory.EOMIS_LOGIN_REFUSED:
                self._pause_after_login_refused(fs=fs, project_id=project_id)
            raise

    @staticmethod
    def _pause_after_login_refused(*, fs: GCSFileSystem, project_id: str) -> None:
        """Writes the co_contact_note pause marker so no later request logs in with
        credentials eOMIS refused, until a person clears it."""
        try:
            pause_flow(fs=fs, project_id=project_id, flow_name=CO_CONTACT_NOTE_FLOW_KEY)
        except Exception as e:
            # The request still fails with the login error; this only reports that
            # later requests may log in again.
            logging.error(
                "US_CO contact note: eOMIS refused the login and writing the [%s] "
                "pause marker failed with [%s]. Pause the flow by hand.",
                CO_CONTACT_NOTE_FLOW_KEY,
                type(e).__name__,
            )
            return
        logging.error(
            "US_CO contact note: eOMIS refused the login, so the [%s] pause marker "
            "was written and no request will log in until it is cleared. Once the "
            "login is fixed, resume with: %s",
            CO_CONTACT_NOTE_FLOW_KEY,
            resume_command(project_id=project_id, flow_name=CO_CONTACT_NOTE_FLOW_KEY),
        )

    def create_status_tracker(self) -> UsCoContactNoteStatusTracker:
        return UsCoContactNoteStatusTracker()

    @property
    def operation_action_description(self) -> str:
        return "Inserting contact note into eOMIS"
