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
"""US_CO contact note writeback, which will save a Supervision Contact in eOMIS."""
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
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_codes import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
)
from recidiviz.common.constants.states import StateCode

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
    Staff, so it must be numeric for every caller, Recidiviz users included.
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


class UsCoContactNoteWritebackExecutor(
    WritebackExecutorInterface[UsCoContactNoteRequestData]
):
    """Stub writeback executor for CO contact notes.

    CO uses different auth and transport than TN. This stub is a placeholder
    for the full implementation.
    """

    @classmethod
    def for_request(
        cls, request: UsCoContactNoteRequestData
    ) -> "UsCoContactNoteWritebackExecutor":
        return cls(request)

    def execute(self) -> None:
        raise NotImplementedError("US_CO contact note writeback not yet implemented")

    def create_status_tracker(self) -> UsCoContactNoteStatusTracker:
        return UsCoContactNoteStatusTracker()

    @property
    def operation_action_description(self) -> str:
        return "Inserting contact note into eOMIS"
