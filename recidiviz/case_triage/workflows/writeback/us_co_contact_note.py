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
import logging
from datetime import datetime
from typing import Literal
from zoneinfo import ZoneInfo

from pydantic import field_validator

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
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteFailureCategory,
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_contact_client import (
    UsCoEomisContactClient,
    UsCoSupervisionContactForm,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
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

# Longest contact duration eOMIS accepts, since its duration field holds three digits.
MAX_CONTACT_DURATION_MINUTES = 999

# The eOMIS account the executor logs in as.
# TODO(CO-1002): Switch to CDOC's separate contact notes writeback account once
# CDOC provisions it.
US_CO_CONTACT_NOTE_EOMIS_ACCOUNT = SERVICE_ACCOUNT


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
            "noteBody": "Met with client at the office."
        }

    staffId is the officer's eOMIS PARTYID, which the executor posts as Contact
    Staff, so it must be numeric for every caller. The insert_contact_note route
    rejects Recidiviz users in production. In staging, a Recidiviz user sends the
    PARTYID of the officer they are impersonating.
    contactNoteDateTime may carry a UTC offset, as in "2026-11-12T17:00:00Z",
    and the model converts it to Colorado local time. A time with no offset is
    already Colorado local time. employmentStatus may be omitted.

    The frontend does not send author_given_names or author_surname. The
    insert_contact_note route sets both from the caller's Auth0 token, replacing
    anything the request sent, and they travel with the request when it is queued.
    """

    state_code: Literal["US_CO"] = StateCode.US_CO.value
    person_external_id_type: Literal["US_CO_OFFENDERID"]
    staff_id_type: Literal["US_CO_PARTYID"]
    # TODO(CO-1028): Accept eOMIS contact codes, such as 031, 101, 043, and 301. Each
    # code requires its own extra fields, so add them once we decide which codes
    # to support.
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
    def validate_and_convert_contact_note_date_time(cls, v: datetime) -> datetime:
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
    requested office, officer and contact details, and the note with its author
    line. The insert_contact_note route sets the author name before the request
    reaches the executor."""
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
        contact_codes=[],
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
