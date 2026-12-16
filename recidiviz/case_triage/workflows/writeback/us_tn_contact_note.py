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
"""US_TN contact note writeback implementation."""
import itertools
import json
import logging
import re
import unicodedata
from datetime import datetime, timezone
from enum import Enum
from http import HTTPStatus
from typing import List, Literal
from zoneinfo import ZoneInfo

from google.cloud.firestore_v1 import transforms
from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from recidiviz.case_triage.workflows.constants import ExternalSystemRequestStatus
from recidiviz.case_triage.workflows.writeback.base import (
    WritebackExecutorInterface,
    WritebackRejectedError,
    WritebackRequestData,
    WritebackStatusTracker,
)
from recidiviz.case_triage.workflows.writeback.contact_note import (
    ContactNoteRequestData,
)
from recidiviz.case_triage.workflows.writeback.transports.rest import (
    BearerTokenLoginAuth,
    RestTransport,
    RestTransportConfig,
)
from recidiviz.common.constants.state.external_id_types import (
    US_TN_DOC,
    US_TN_STAFF_TOMIS,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.common.http import HttpMethod
from recidiviz.firestore.firestore_client import FirestoreClientImpl
from recidiviz.utils.environment import in_gcp_production
from recidiviz.utils.secrets import get_secret

COMPLIANT_REPORTING_STATUS_DOC_ID = "usTnCompliantReporting2025Policy"
EXPIRATION_STATUS_DOC_ID = "usTnExpiration"
CONTACT_NOTE_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")

# TOMIS 2.0 reads note timestamps as Tennessee local time with no offset.
TOMIS_TIME_ZONE = ZoneInfo("America/Chicago")

# The CASENOTE_TYPE lookup code for "Compliant Reporting".
TOMIS_COMPLIANT_REPORTING_CONTACT_TYPE = "14"

TOMIS_COMPLIANT_REPORTING_REFERRAL_COMMENT = (
    "Compliant Reporting referral to supervisor"
)

# TOMIS can reject lines with non-ASCII characters. Each replacement is a single
# character so a line never grows past the 70 character limit.
_TOMIS_ASCII_REPLACEMENTS = str.maketrans(
    {
        "\u2022": "-",  # bullet
        "\u25cf": "-",  # black circle
        "\u25aa": "-",  # small black square
        "\u2013": "-",  # en dash
        "\u2014": "-",  # em dash
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u00a0": " ",  # non-breaking space
    }
)


def to_tomis_ascii(line: str) -> str:
    """Returns line with common punctuation mapped to ASCII, accents stripped from
    letters, and any other non-ASCII character removed."""
    decomposed = unicodedata.normalize("NFD", line.translate(_TOMIS_ASCII_REPLACEMENTS))
    return decomposed.encode("ascii", "ignore").decode("ascii")


class UsTnContactTypeCode(Enum):
    # Expiration code
    TEPE = "TEPE"

    # Referral code
    REIO = "REIO"

    # Denial codes
    DEIO = "DEIO"
    DEIR = "DEIR"
    DECF = "DECF"
    DEDF = "DEDF"
    DEDU = "DEDU"
    DECT = "DECT"
    DECR = "DECR"
    DEIJ = "DEIJ"

    # Voter's rights codes
    VRRE = "VRRE"
    VRRI = "VRRI"


# TOMIS 2.0 records Compliant Reporting denials under one case note type and puts
# the reason in the comment instead of a per-reason code. The wording follows
# TOMIS's description of each 1.0 code.
TOMIS_DENIAL_REASON_COMMENTS: dict[UsTnContactTypeCode, str] = {
    UsTnContactTypeCode.DEIO: "Denied for IOT",
    UsTnContactTypeCode.DEIR: "Denied for failure to report as instructed",
    UsTnContactTypeCode.DECF: "Denied, no effort to pay fine and costs",
    UsTnContactTypeCode.DEDF: "Denied, no effort to pay fees",
    UsTnContactTypeCode.DEDU: "Denied, serious compliance problems",
    UsTnContactTypeCode.DECT: (
        "Denied compliant reporting, insufficient time in supervision level"
    ),
    UsTnContactTypeCode.DECR: "Denied compliant reporting due to criminal record",
    UsTnContactTypeCode.DEIJ: "Compliant reporting not allowed per court",
}


class UsTnVotersRightsCode(Enum):
    VRRE = "VRRE"
    VRRI = "VRRI"

    def to_contact_type_code(self) -> UsTnContactTypeCode:
        match self:
            case UsTnVotersRightsCode.VRRE:
                return UsTnContactTypeCode.VRRE
            case UsTnVotersRightsCode.VRRI:
                return UsTnContactTypeCode.VRRI


class UsTnTEPEContactNoteRequestData(WritebackRequestData):
    """Model for the legacy `insert_tepe_contact_note` endpoint."""

    person_external_id: str
    staff_id: str
    contact_note_date_time: datetime
    contact_note: dict[int, list[str]]
    voters_rights_code: UsTnVotersRightsCode | None = None

    @field_validator("contact_note")
    @classmethod
    def validate_contact_note(cls, v: dict[int, list[str]]) -> dict[int, list[str]]:
        return UsTnContactNoteRequestData.validate_contact_note(v)

    def to_new_request_data(self) -> "UsTnContactNoteRequestData":
        return UsTnContactNoteRequestData(
            person_external_id=self.person_external_id,
            person_external_id_type=US_TN_DOC,
            staff_id=self.staff_id,
            staff_id_type=US_TN_STAFF_TOMIS,
            contact_note_date_time=self.contact_note_date_time,
            contact_type_codes=(
                [UsTnContactTypeCode.TEPE]
                + (
                    [self.voters_rights_code.to_contact_type_code()]
                    if self.voters_rights_code
                    else []
                )
            ),
            contact_note=self.contact_note,
            should_queue_task=self.should_queue_task,
        )


class UsTnContactNoteRequestData(ContactNoteRequestData):
    """Writeback request data for inserting a contact note in TN"""

    state_code: Literal["US_TN"] = StateCode.US_TN.value
    person_external_id_type: Literal["US_TN_DOC"]
    staff_id_type: Literal["US_TN_STAFF_TOMIS"]
    contact_note: dict[int, list[str]]
    contact_type_codes: List[UsTnContactTypeCode]
    # Used only as a Firestore status-doc key for non-TEPE contact notes; not
    # sent to TOMIS.
    contact_note_id: str | None = None

    @field_validator("contact_type_codes")
    @classmethod
    def validate_contact_type_codes(
        cls, v: List[UsTnContactTypeCode]
    ) -> List[UsTnContactTypeCode]:
        """Validates contact type code constraints including count limits and
        allowed code combinations."""
        if not v:
            raise ValueError("At least one contact type code must be specified.")

        if len(v) > 10:
            raise ValueError("No more than ten contact type codes may be specified.")

        voters_rights_codes = {UsTnContactTypeCode.VRRE, UsTnContactTypeCode.VRRI}
        denial_codes = {
            UsTnContactTypeCode.DEIO,
            UsTnContactTypeCode.DEIR,
            UsTnContactTypeCode.DECF,
            UsTnContactTypeCode.DEDF,
            UsTnContactTypeCode.DEDU,
            UsTnContactTypeCode.DECT,
            UsTnContactTypeCode.DECR,
            UsTnContactTypeCode.DEIJ,
        }
        code_set = set(v)

        has_tepe = UsTnContactTypeCode.TEPE in code_set
        has_reio = UsTnContactTypeCode.REIO in code_set
        has_denial = bool(code_set & denial_codes)

        # Voter's rights codes can't be used alone
        if code_set <= voters_rights_codes:
            raise ValueError(
                "Voter's rights codes (VRRE, VRRI) cannot be used without an "
                "accompanying contact type code."
            )

        # TEPE can only be used alone or with a single voter's rights code
        if has_tepe and not code_set <= (
            {UsTnContactTypeCode.TEPE} | voters_rights_codes
        ):
            raise ValueError(
                "TEPE may only be used alone or with a single voter's rights code "
                "(VRRE or VRRI)."
            )
        if has_tepe and len(code_set & voters_rights_codes) > 1:
            raise ValueError("TEPE may be used with at most one voter's rights code.")

        # REIO must be used alone
        if has_reio and len(v) > 1:
            raise ValueError("REIO must be used alone.")

        # Denial codes can be combined together but not mixed with other codes
        if has_denial and not code_set <= denial_codes:
            raise ValueError(
                "Denial codes cannot be mixed with other contact type codes."
            )

        return v

    @field_validator("contact_note")
    @classmethod
    def validate_contact_note(cls, v: dict[int, list[str]]) -> dict[int, list[str]]:
        """
        Validates the shape of the contact note for US_TN.

        The note should be a dictionary, where the key is an integer representing the page number and
        the value is a list of strings (each string is a line in the page).

        The frontend still wraps notes to TOMIS 1.0's page limits, which build_tomis_comment
        undoes when it builds the single TOMIS 2.0 comment:
        - Pages must be numbered 1-10.
        - Each page can have a maximum of 10 lines.
        - Each line must be <= 70 characters.
        - Lines are reduced to ASCII with to_tomis_ascii.

        Since we might receive a subset of pages for a note, i.e. if some pages failed and others succeeded, the
        dictionary structure enables us to specify the page number.
        """
        if not v:
            raise ValueError("Note must be non-empty")

        if min(v.keys()) < 1 or max(v.keys()) > 10:
            raise ValueError("Page number provided is outside the 1-10 range.")

        for page_num in sorted(v):
            lines = v[page_num]
            if len(lines) > 10:
                raise ValueError(f"Page {page_num} has too many lines, maximum is 10")
            if any(len(line) > 70 for line in lines):
                raise ValueError(
                    f"Line in page {page_num} has too many characters, maximum is 70"
                )

        return {
            page_num: [to_tomis_ascii(line) for line in lines]
            for page_num, lines in v.items()
        }

    @model_validator(mode="after")
    def validate_contact_note_id(self) -> "UsTnContactNoteRequestData":
        """Non-TEPE status tracking is keyed by FE-generated contact note id."""
        if UsTnContactTypeCode.TEPE in self.contact_type_codes:
            return self

        if not self.contact_note_id:
            raise ValueError("contactNoteId is required for non-TEPE contact notes.")

        if not CONTACT_NOTE_ID_PATTERN.fullmatch(self.contact_note_id):
            raise ValueError(
                "contactNoteId may only contain letters, numbers, underscores, "
                "and hyphens."
            )

        return self


def _to_tomis_local_iso(value: datetime) -> str:
    """Returns value as a Tennessee local timestamp with no offset, e.g.
    "2026-11-10T15:18:33" for 2026-11-10T21:18:33Z."""
    if value.tzinfo is None:
        raise ValueError(f"Expected a timezone-aware datetime, got [{value}]")
    return (
        value.astimezone(TOMIS_TIME_ZONE)
        .replace(tzinfo=None, microsecond=0)
        .isoformat()
    )


def build_tomis_comment(
    *,
    contact_type_codes: List[UsTnContactTypeCode],
    contact_note: dict[int, list[str]],
) -> str:
    """Returns the single TOMIS 2.0 comment for a contact note.

    The frontend sends the officer's text wrapped into 70 character lines for
    TOMIS 1.0. A Compliant Reporting note rejoins those lines into paragraphs
    under a line per denial reason, or under the referral line for REIO. For
    example, DEDF and DEDU with the lines

        ["Balance is $450 and no payment has been made since", "March."]

    produce

        Denied, no effort to pay fees
        Denied, serious compliance problems
        Balance is $450 and no payment has been made since March.

    A TEPE note is a template laid out line by line, so its lines are kept as
    sent, joined with newlines.
    """
    lines = [line for page in sorted(contact_note) for line in contact_note[page]]
    if UsTnContactTypeCode.TEPE in contact_type_codes:
        return "\n".join(lines)

    # A wrapped line break replaced a single space, and a blank line separates
    # paragraphs the officer typed.
    officer_paragraphs = [
        " ".join(paragraph_lines)
        for has_text, paragraph_lines in itertools.groupby(lines, key=bool)
        if has_text
    ]
    if UsTnContactTypeCode.REIO in contact_type_codes:
        heading_lines = [TOMIS_COMPLIANT_REPORTING_REFERRAL_COMMENT]
    else:
        heading_lines = [
            TOMIS_DENIAL_REASON_COMMENTS[code] for code in contact_type_codes
        ]
    return "\n".join(heading_lines + officer_paragraphs)


def tomis_contact_types(contact_type_codes: List[UsTnContactTypeCode]) -> list[str]:
    """Returns the TOMIS 2.0 contactType values for a note with contact_type_codes.
    TEPE notes keep their 1.0 codes, and Compliant Reporting notes use the
    Compliant Reporting case note type."""
    if UsTnContactTypeCode.TEPE in contact_type_codes:
        return [code.value for code in contact_type_codes]
    return [TOMIS_COMPLIANT_REPORTING_CONTACT_TYPE]


class TomisContactNoteRequest(BaseModel):
    """Models the request body sent to TOMIS 2.0 to insert one contact note."""

    model_config = ConfigDict(frozen=True)

    offender_id: str
    staff_id: str
    contact_note_date_time: datetime
    posted_date_time: datetime
    contact_types: list[str]
    comment: str

    @classmethod
    def from_request_data(
        cls,
        request_data: "UsTnContactNoteRequestData",
        *,
        posted_date_time: datetime,
    ) -> "TomisContactNoteRequest":
        """Build a TOMIS request, swapping in test IDs when not in production."""
        if not in_gcp_production() or request_data.staff_id == "RECIDIVIZ":
            offender_id = get_secret("workflows_us_tn_test_offender_id")
            staff_id = get_secret("workflows_us_tn_test_user_id")
            if offender_id is None or staff_id is None:
                raise ValueError("Missing OffenderId and/or StaffId secret")
        else:
            offender_id = request_data.person_external_id
            staff_id = request_data.staff_id

        return cls(
            offender_id=offender_id,
            staff_id=staff_id,
            contact_note_date_time=request_data.contact_note_date_time,
            posted_date_time=posted_date_time,
            contact_types=tomis_contact_types(request_data.contact_type_codes),
            comment=build_tomis_comment(
                contact_type_codes=request_data.contact_type_codes,
                contact_note=request_data.contact_note,
            ),
        )

    def to_json(self) -> str:
        posted_date = _to_tomis_local_iso(self.posted_date_time)
        return json.dumps(
            {
                "offenderId": self.offender_id,
                "contactNoteDateTime": _to_tomis_local_iso(self.contact_note_date_time),
                "comment": self.comment,
                "postedByStaffId": self.staff_id,
                "postedDate": posted_date,
                "lastUpdateUserId": self.staff_id,
                "lastUpdateDate": posted_date,
                "contactNoteTypes": [
                    {"contactType": contact_type} for contact_type in self.contact_types
                ],
            }
        )


TOMIS_TRANSPORT_CONFIG = RestTransportConfig(
    system_name="TOMIS",
    url_secret="workflows_us_tn_tomis2_api_url",  # nosec
    credential_secret="workflows_us_tn_tomis2_api_credentials",
    test_url_secret="workflows_us_tn_tomis2_api_test_url",
    test_credential_secret="workflows_us_tn_tomis2_api_test_credentials",
    request_path="/Recidiviz/ContactNote",
    auth_strategy=BearerTokenLoginAuth(
        login_path="/Authentication/token", timeout_seconds=60
    ),
    http_method=HttpMethod.POST,
    rejection_status_codes=frozenset({HTTPStatus.BAD_REQUEST}),
)


# TODO(#70781): Record status in Postgres only, through
# WritebackRequestStatusTracker, once the staff app sends idempotency keys.
class UsTnContactNoteStatusTracker(WritebackStatusTracker):
    """Tracks writeback status for US_TN contact notes in Firestore."""

    def __init__(
        self,
        person_external_id: str,
        contact_note_date_time: datetime,
        contact_type_codes: List[UsTnContactTypeCode],
        contact_note_id: str | None,
        firestore_client: FirestoreClientImpl,
    ) -> None:
        self.person_external_id = person_external_id
        self.contact_date_time = contact_note_date_time
        self.contact_type_codes = contact_type_codes
        self.contact_note_id = contact_note_id
        self.firestore_client = firestore_client

    def _is_tepe(self) -> bool:
        return UsTnContactTypeCode.TEPE in self.contact_type_codes

    def _firestore_path(self) -> str:
        record_id = f"{StateCode.US_TN.value.lower()}_{self.person_external_id}"

        contact_id = (
            # TODO(#70782): Differentiate when multiple expirations are entered
            # for the same person.
            EXPIRATION_STATUS_DOC_ID
            if self._is_tepe()
            else COMPLIANT_REPORTING_STATUS_DOC_ID
        )
        return f"clientUpdatesV2/{record_id}/clientOpportunityUpdates/{contact_id}"

    def _contact_note_update_metadata(self) -> dict[str, object]:
        return {
            "submitted": {"date": self.contact_date_time},
            self.firestore_client.timestamp_key: datetime.now(timezone.utc),
        }

    def _contact_note_update(self, update: dict[str, object]) -> dict[str, object]:
        contact_note_update = {
            **self._contact_note_update_metadata(),
            **update,
        }

        if self._is_tepe():
            return {"contactNote": contact_note_update}

        if self.contact_note_id is None:
            raise ValueError("contact_note_id is required for non-TEPE contact notes.")

        return {"contactNote": {self.contact_note_id: contact_note_update}}

    def set_status(self, status: ExternalSystemRequestStatus) -> None:
        update: dict[str, object] = {"status": status.value}
        if status is ExternalSystemRequestStatus.IN_PROGRESS:
            # A merge write keeps the error from a previous attempt unless we
            # delete it, and TEPE notes for a person all share one document.
            update["error"] = transforms.DELETE_FIELD
        self.firestore_client.set_document(
            self._firestore_path(),
            self._contact_note_update(update),
            merge=True,
        )

    def set_error(self, error: str) -> None:
        self.firestore_client.set_document(
            self._firestore_path(),
            self._contact_note_update({"error": error}),
            merge=True,
        )


class UsTnContactNoteWritebackExecutor(
    WritebackExecutorInterface[UsTnContactNoteRequestData]
):
    """Writeback implementation for TN contact note."""

    def __init__(self, request: UsTnContactNoteRequestData) -> None:
        super().__init__(request)
        self._tracker = UsTnContactNoteStatusTracker(
            self.request.person_external_id,
            self.request.contact_note_date_time,
            self.request.contact_type_codes,
            self.request.contact_note_id,
            FirestoreClientImpl(),
        )

    def execute(self) -> None:
        transport = RestTransport(
            TOMIS_TRANSPORT_CONFIG,
            # TODO(#68802): Centralize logic for detecting a Recidiviz user in writeback code.
            use_test_url=in_gcp_production() and self.request.staff_id == "RECIDIVIZ",
        )
        tomis_request = TomisContactNoteRequest.from_request_data(
            self.request, posted_date_time=datetime.now(timezone.utc)
        )
        result = transport.send(tomis_request.to_json()).json()
        if result["isSuccess"]:
            return

        # The error text can name the offender, so it goes to the person's own
        # Firestore doc and not the logs.
        self._tracker.set_error(result["error"])
        logging.error(
            "TOMIS rejected contact note with codes %s",
            [code.value for code in self.request.contact_type_codes],
        )
        raise WritebackRejectedError("TOMIS rejected contact note")

    def create_status_tracker(self) -> UsTnContactNoteStatusTracker:
        return self._tracker

    @property
    def operation_action_description(self) -> str:
        return "Inserting contact note into TOMIS"
