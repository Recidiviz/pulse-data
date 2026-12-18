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
"""HTTP client that saves a Supervision Contact on a person's record in Colorado's
eOMIS, through the PPSS034 screens, as the CDOC service account.

One write walks the same pages a person would, with no browser:

1. Log in and select the person.
2. GET the PPSS034A contacts listing, whose form starts an add.
3. POST the listing form with option=prepareToAdd for a blank PPSS034B form.
4. POST that form with option=contactTypeChosen and our contact location. eOMIS
   answers with the form plus that location's screen extension. Check that the
   form's Office, Contact Method and Employment Status dropdowns offer our values.
5. For each contact code, in order, POST that form with
   option=refreshSubextensions and the code chosen in the next empty slot. eOMIS
   answers with the form plus that code's fields. Check that they are all there
   and that the code's dropdowns offer our values.
6. POST the last form with option=addAndPrepareToUpdate to save, and check the
   response for eOMIS's success message.
7. GET the detail page (option=detail) of the contact at the posted date and
   time, and check it holds our values, our note and our contact codes.
8. Log out.

Every POST sends the previous page's form the way a browser serializes it, with
our values filled in, followed by the session uuid. A refresh then sends four
more fields naming the new code, which the screen's JavaScript appends.
"""
import html
import logging
import re
import threading
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from urllib.parse import urlencode

import attr
import requests
from bs4 import BeautifulSoup, Tag

from recidiviz.case_triage.workflows.writeback.us_co_contact_code_subextension import (
    CONTACT_CODES_FIELD,
    REVISION_NUMBER_FIELD,
    UsCoContactCodeSubextension,
    added_codes_by_slot,
    code_field_name,
    code_select_field_name,
    empty_code_select_field_name,
    is_contact_code_field_safe_to_print,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteFailureCategory,
    UsCoContactNoteStep,
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_text_formatting import (
    format_rich_text,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
)
from recidiviz.common import attr_validators
from recidiviz.eomis.client import EomisRunMustStop, EomisSessionExpired
from recidiviz.eomis.credentials import EomisCredentials
from recidiviz.eomis.parsing import input_values
from recidiviz.eomis.us_co.co_client import (
    CoServiceAccountClient,
    EomisLoginRefused,
    SlowResponseBackoff,
)

CONTACT_SCREEN_TASK = "ClientSupervisionContactServlet"
CONTACT_LISTING_IO_NAME = "PPSS034A"
CONTACT_FORM_IO_NAME = "PPSS034B"

# What the Supervision Contacts menu item sends.
CONTACT_LISTING_BROWSE_PARAMS = {
    "task": CONTACT_SCREEN_TASK,
    "option": "browse",
    "_fromMenu": "Y",
    "offenderInfo": "Y",
    "IO_NAME": CONTACT_LISTING_IO_NAME,
    "TC": "0",
    "fromMenu": "Y",
}

PREPARE_TO_ADD_OPTION = "prepareToAdd"
CONTACT_TYPE_CHOSEN_OPTION = "contactTypeChosen"
REFRESH_SUBEXTENSIONS_OPTION = "refreshSubextensions"
ADD_AND_PREPARE_TO_UPDATE_OPTION = "addAndPrepareToUpdate"
CONTACT_DETAIL_OPTION = "detail"

CONTACT_FORM_TITLE = "PPSS034B - Supervision Contact"

# How eOMIS writes a contact's date and 24-hour time in the posted contactDate
# and contactTime fields.
_CONTACT_DATE_FORMAT = "%m/%d/%Y"
_CONTACT_TIME_FORMAT = "%H:%M:%S"

# The save response shows this, JavaScript-escaped, when eOMIS adds the contact.
# An update shows "Record updated" through the same call instead, which must not
# count as an add. The message alone doesn't confirm a save: eOMIS answers a save
# with the contacts listing, and in training that page also said a contact 10
# seconds after the posted time "no longer exists". add_contact reads the
# contact back as well. eOMIS holds at most one contact per person, date and
# time, and answers a save at a taken date and time without this message.
SAVE_SUCCESS_MARKER = (
    'top.addMessage("info", '
    '"\\x3Cb\\x3ERecord\\x20added\\x20successfully\\x3C\\x2Fb\\x3E")'
)

# A textarea and its raw body.
_TEXTAREA_RE = re.compile(
    r"<textarea\b[^>]*\sname=['\"]([^'\"]+)['\"][^>]*>(.*?)</textarea>",
    re.DOTALL | re.IGNORECASE,
)

# The fields the screen's JavaScript appends after the uuid when a person chooses
# a contact code, which name the code to add.
_SUBEXTENSION_DETAIL_BEAN_NAME_FIELD = "subExtnDetailBeanName"
_SUBEXTENSION_CODE_TABLE_FIELD = "subExtnCodeTable"
_SUBEXTENSION_CODE_VALUE_FIELD = "subExtnCodeValue"
_SUBEXTENSION_CALLED_METHOD_FIELD = "subExtnCalledMethod"

# The eOMIS code table that contact codes come from, and the screen's bean that
# holds them, which a refresh names.
_CONTACT_CODE_TABLE = "CO_CONTACTCODE"
_SUBEXTENSION_DETAIL_BEAN_NAME = "detail"
# The subExtnCalledMethod a browser posts on training when a person chooses a
# code. It names contactTypeChosen, the option that added the location's screen
# extension, not refreshSubextensions.
_SUBEXTENSION_CALLED_METHOD = CONTACT_TYPE_CHOSEN_OPTION

# Fields naming people present at the contact. The screen's JavaScript requires
# numCollateral (# Others Present) to equal how many are filled in. Recidiviz
# names no one, so it posts these blank and numCollateral as 0.
_NAMED_PARTICIPANT_FIELDS = (
    "secondStaff",
    "thirdStaff",
    "relative",
    "employer",
    "agencyName",
)

# The mode field of a stored contact's detail page. After a refused save, eOMIS
# can answer a detail request with the add form, whose mode is "add" and which
# echoes the posted values.
_DETAIL_MODE = "view"

# PPSS034B field names this client posts and reads back. _check_dropdowns_offer
# checks that the form offers the posted office, method and employment status.
_CONTACT_DATE_FIELD = "contactDate"
_CONTACT_TIME_FIELD = "contactTime"
_OFFICE_FIELD = "contactOffice"
_CONTACT_STAFF_FIELD = "contactStaff"
_CONTACT_TYPE_FIELD = "contactType"
_CONTACT_METHOD_FIELD = "contactMethod"
_CONTACT_DURATION_FIELD = "contactDuration"
_NUM_COLLATERAL_FIELD = "numCollateral"
_EMPLOYMENT_STATUS_FIELD = "employmentStatus"
_CONTACT_COMMENTS_FIELD = "contactComments"
_UUID_FIELD = "uuid"

# Contact fields whose values are eOMIS codes or counts, so they may be printed.
# Every other contact field may hold the note, a PARTYID, the OFFENDERID or the
# session uuid.
_CONTACT_FIELDS_SAFE_TO_PRINT = frozenset(
    {
        _CONTACT_TYPE_FIELD,
        _CONTACT_METHOD_FIELD,
        _CONTACT_DURATION_FIELD,
        _NUM_COLLATERAL_FIELD,
    }
)

# The fields compared between what we posted and the saved contact's detail page,
# which carries the date and time as origContactDate and origContactTime.
_SAVED_FIELD_BY_POSTED_FIELD = {
    _CONTACT_STAFF_FIELD: _CONTACT_STAFF_FIELD,
    _OFFICE_FIELD: _OFFICE_FIELD,
    _CONTACT_TYPE_FIELD: _CONTACT_TYPE_FIELD,
    _CONTACT_METHOD_FIELD: _CONTACT_METHOD_FIELD,
    _CONTACT_DATE_FIELD: "origContactDate",
    _CONTACT_TIME_FIELD: "origContactTime",
    _CONTACT_DURATION_FIELD: _CONTACT_DURATION_FIELD,
    _EMPLOYMENT_STATUS_FIELD: _EMPLOYMENT_STATUS_FIELD,
}


def is_save_field_safe_to_print(field_name: str) -> bool:
    """Returns whether the save field field_name holds only an eOMIS code, a count
    or a revision number, so its value may be printed. Every other field may hold
    note text, text an officer wrote for a contact code, a PARTYID, the
    OFFENDERID or the session uuid."""
    return field_name in _CONTACT_FIELDS_SAFE_TO_PRINT or (
        is_contact_code_field_safe_to_print(field_name)
    )


_NON_SUBMITTED_INPUT_TYPES = frozenset({"submit", "button", "image", "reset", "file"})


def format_contact_comments(*, note_body: str, author_line: str) -> str:
    """Returns the contactComments value for a note and the author line that
    follows it, formatted by format_rich_text.

    For example, a note_body of "Met at the office." and an author_line of
    "\n\nEntered via Recidiviz by J. Smith" give:

        <p>Met at the office.</p><p><br></p><p>Entered via Recidiviz by J. Smith</p>
    """
    return format_rich_text(note_body.strip() + author_line)


@attr.define(frozen=True, kw_only=True)
class UsCoSupervisionContactForm:
    """The values Recidiviz fills in on the PPSS034B Supervision Contact form.

    form_values gives them exactly as posted. For example, an office visit on
    November 12, 2026 at 2:30 PM gives (abridged):

        {
            "contactDate": "11/12/2026",
            "contactTime": "14:30:00",
            "contactTimeDisplay": "02:30:00 PM",
            "contactType": "OV2",
            "numCollateral": "0",
            "contactComments": "<p>Met at the office.</p><p><br></p><p>Entered ...</p>",
        }
    """

    contact_date_time: datetime = attr.ib(validator=attr_validators.is_naive_datetime)
    """When the contact happened, in Colorado local time with no time zone, as
    eOMIS records it."""

    contact_office_party_id: str = attr.ib(validator=attr_validators.is_ascii_digit_str)
    """The eOMIS organization PARTYID of the office the contact is recorded under."""

    contact_staff_party_id: str = attr.ib(validator=attr_validators.is_ascii_digit_str)
    """The officer's eOMIS PARTYID, posted as Contact Staff."""

    contact_location: UsCoContactLocation = attr.ib(
        validator=attr.validators.instance_of(UsCoContactLocation)
    )
    """Contact Location, which selects the screen extension eOMIS adds to the form."""

    contact_method: UsCoContactMethod = attr.ib(
        validator=attr.validators.instance_of(UsCoContactMethod)
    )
    """Contact Method."""

    contact_duration_minutes: int = attr.ib(validator=attr_validators.is_positive_int)
    """How long the contact lasted, in minutes."""

    employment_status: UsCoEmploymentStatus | None = attr.ib(
        validator=attr.validators.optional(
            attr.validators.instance_of(UsCoEmploymentStatus)
        )
    )
    """The person's employment status, or None to leave the optional field blank."""

    contact_comments: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """The note as posted, built by format_contact_comments."""

    contact_codes: list[UsCoContactCodeSubextension] = attr.ib(
        validator=attr_validators.is_list_of(UsCoContactCodeSubextension)
    )
    """The contact codes to add, each with its fields, in the order eOMIS slots
    them. Each code appears at most once."""

    def __attrs_post_init__(self) -> None:
        codes = [subextension.code.value for subextension in self.contact_codes]
        repeated = sorted({code for code in codes if codes.count(code) > 1})
        if repeated:
            raise ValueError(f"Contact codes {repeated} appear more than once")

    @classmethod
    def build(
        cls,
        *,
        contact_date_time: datetime,
        contact_office_party_id: str,
        contact_staff_party_id: str,
        contact_location: UsCoContactLocation,
        contact_method: UsCoContactMethod,
        contact_duration_minutes: int,
        employment_status: UsCoEmploymentStatus | None,
        note_body: str,
        author_line: str,
        contact_codes: list[UsCoContactCodeSubextension],
    ) -> "UsCoSupervisionContactForm":
        """Returns the form for a note, formatting note_body and author_line with
        format_contact_comments. Other arguments are as the fields."""
        return cls(
            contact_date_time=contact_date_time,
            contact_office_party_id=contact_office_party_id,
            contact_staff_party_id=contact_staff_party_id,
            contact_location=contact_location,
            contact_method=contact_method,
            contact_duration_minutes=contact_duration_minutes,
            employment_status=employment_status,
            contact_comments=format_contact_comments(
                note_body=note_body, author_line=author_line
            ),
            contact_codes=contact_codes,
        )

    @property
    def contact_date(self) -> str:
        """Returns the contact date as eOMIS posts it, MM/DD/YYYY."""
        return self.contact_date_time.strftime(_CONTACT_DATE_FORMAT)

    @property
    def contact_time(self) -> str:
        """Returns the contact time as the hidden contactTime field posts it,
        24-hour HH:MM:SS."""
        return self.contact_date_time.strftime(_CONTACT_TIME_FORMAT)

    @property
    def contact_time_display(self) -> str:
        """Returns the contact time as the visible clock field shows it, 12-hour
        HH:MM:SS AM."""
        return self.contact_date_time.strftime("%I:%M:%S %p")

    @property
    def num_collateral(self) -> int:
        """Returns # Others Present, which must equal the number of named
        participants. Recidiviz names none."""
        return 0

    @property
    def form_values(self) -> dict[str, str]:
        """Returns the PPSS034B fields this form sets, as posted."""
        return {
            _CONTACT_DATE_FIELD: self.contact_date,
            "contactDateDATE": self.contact_date,
            "contactTimeDisplay": self.contact_time_display,
            "contactTimePREV": self.contact_time_display,
            _CONTACT_TIME_FIELD: self.contact_time,
            _OFFICE_FIELD: self.contact_office_party_id,
            _CONTACT_STAFF_FIELD: self.contact_staff_party_id,
            _CONTACT_TYPE_FIELD: self.contact_location.value,
            _CONTACT_METHOD_FIELD: self.contact_method.value,
            _NUM_COLLATERAL_FIELD: str(self.num_collateral),
            _CONTACT_DURATION_FIELD: str(self.contact_duration_minutes),
            _EMPLOYMENT_STATUS_FIELD: (
                self.employment_status.value if self.employment_status else ""
            ),
            _CONTACT_COMMENTS_FIELD: self.contact_comments,
        }

    def contact_code_form_values(self, *, slot_count: int) -> dict[str, str]:
        """Returns the fields of the contact codes in the first slot_count slots,
        each in its slot, as posted. The contact fields are in form_values."""
        return {
            name: value
            for slot, subextension in enumerate(self.contact_codes[:slot_count])
            for name, value in subextension.form_values(slot).items()
        }


class UnexpectedContactScreenPage(Exception):
    """eOMIS answered with a page whose structure this client doesn't recognize.
    Messages describe the structure only, never page content."""


def browser_form_payload(page_html: str) -> list[tuple[str, str]]:
    """Returns the fields a browser submits from the page's first form, in document
    order: every named, enabled input except buttons, checkboxes and radios only
    when checked, each select's selected (or else first) option, skipping selects
    with no options, and each textarea. Repeated names stay repeated."""
    form = BeautifulSoup(page_html, "html.parser").find("form")
    if not isinstance(form, Tag):
        raise UnexpectedContactScreenPage("Page has no form")
    payload: list[tuple[str, str]] = []
    for element in form.find_all(["input", "select", "textarea"]):
        name = element.get("name")
        if not name or element.has_attr("disabled"):
            continue
        if element.name == "input":
            input_type = str(element.get("type") or "text").lower()
            if input_type in _NON_SUBMITTED_INPUT_TYPES:
                continue
            if input_type in ("checkbox", "radio") and not element.has_attr("checked"):
                continue
            payload.append((str(name), str(element.get("value", ""))))
        elif element.name == "select":
            options = element.find_all("option")
            if not options:
                continue
            option = element.find("option", selected=True) or options[0]
            payload.append((str(name), str(option.get("value", option.get_text()))))
        else:
            payload.append((str(name), element.get_text()))
    return payload


def _with_values(
    payload: list[tuple[str, str]], values: dict[str, str]
) -> list[tuple[str, str]]:
    """Returns payload with each named field set to its value in values. Raises
    UnexpectedContactScreenPage if a field isn't on the form."""
    missing = set(values) - {name for name, _ in payload}
    if missing:
        raise UnexpectedContactScreenPage(f"Form has no fields {sorted(missing)}")
    replaced: set[str] = set()
    result = []
    for name, value in payload:
        if name in values and name not in replaced:
            result.append((name, values[name]))
            replaced.add(name)
        else:
            result.append((name, value))
    return result


def _check_fields_appear_once(
    *, payload: list[tuple[str, str]], field_names: set[str]
) -> None:
    """Raises UnexpectedContactScreenPage if any field in field_names appears more
    than once in payload. _with_values sets only the first field of a name, so a
    second would post eOMIS's value after ours."""
    name_counts = Counter(name for name, _ in payload)
    repeated = sorted(name for name in field_names if name_counts[name] > 1)
    if repeated:
        raise UnexpectedContactScreenPage(f"Form repeats fields {repeated}")


def _apply_screen_rules(payload: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Returns payload with the rules the screen enforces only in its JavaScript
    applied: no named participants, and an appointment date and time either both
    set or both blank."""
    participant_fields = {name for name, _ in payload} & set(_NAMED_PARTICIPANT_FIELDS)
    payload = _with_values(payload, {name: "" for name in participant_fields})
    values = dict(payload)
    if bool(values.get("apptDate")) != bool(values.get("apptTime")):
        raise UnexpectedContactScreenPage(
            "Form sets only one of the appointment date and time"
        )
    return payload


class _NoBackoff(SlowResponseBackoff):
    """Never holds requests back, since an officer is waiting on this write. The
    shared client's request timeout bounds each answer instead."""

    def wait(self) -> None:
        return

    def record(self, *, elapsed_seconds: float, is_failure: bool) -> None:
        return


@contextmanager
def _failures_as(step: UsCoContactNoteStep, *, is_save_sent: bool) -> Iterator[None]:
    """Turns a failure inside the block into UsCoContactNoteWritebackError.

    Before the save is sent, only known eOMIS failures are turned: a refused
    login, an outage, a timeout or a lost session (EOMIS_UNAVAILABLE), and a
    page this client can't read (UNEXPECTED_PAGE). Anything else is a bug and
    propagates. Once the save is sent, any failure means eOMIS may or may not hold
    the contact (UNKNOWN_OUTCOME).
    """
    try:
        yield
    except UsCoContactNoteWritebackError:
        raise
    except EomisLoginRefused as e:
        raise UsCoContactNoteWritebackError(
            step=step, category=UsCoContactNoteFailureCategory.EOMIS_LOGIN_REFUSED
        ) from e
    except Exception as e:
        if is_save_sent:
            raise UsCoContactNoteWritebackError(
                step=step, category=UsCoContactNoteFailureCategory.UNKNOWN_OUTCOME
            ) from e
        if isinstance(e, UnexpectedContactScreenPage):
            raise UsCoContactNoteWritebackError(
                step=step, category=UsCoContactNoteFailureCategory.UNEXPECTED_PAGE
            ) from e
        if isinstance(
            e,
            (
                EomisRunMustStop,
                EomisSessionExpired,
                requests.RequestException,
            ),
        ):
            raise UsCoContactNoteWritebackError(
                step=step, category=UsCoContactNoteFailureCategory.EOMIS_UNAVAILABLE
            ) from e
        raise


@attr.define(frozen=True, kw_only=True)
class UsCoContactSavePayload:
    """The addAndPrepareToUpdate request that saves a Supervision Contact, as
    prepare_contact_save builds it.

    For example, fields holds (abridged):

        [
            ("option", "addAndPrepareToUpdate"),
            ("contactType", "OV2"),
            ("contactMethod", "2"),
            ("numCollateral", "0"),
            ("contactComments", "<p>Met at the office.</p><p><br></p><p>Entered ...</p>"),
        ]
    """

    fields: list[tuple[str, str]] = attr.ib(
        validator=attr_validators.is_list, repr=False
    )
    """The form's fields in the order a browser posts them, without the session
    uuid, which add_contact appends when it posts."""

    referer: str = attr.ib(validator=attr_validators.is_non_empty_str, repr=False)
    """URL of the page the form came from, sent as the save's Referer."""

    def __attrs_post_init__(self) -> None:
        if any(name == _UUID_FIELD for name, _ in self.fields):
            raise UnexpectedContactScreenPage(
                f"Form has a [{_UUID_FIELD}] field, which add_contact appends itself"
            )


class UsCoEomisContactClient:
    """HTTP client that saves a Supervision Contact on a person's record in
    Colorado's eOMIS. See the module docstring for the pages it walks.

    For example:

        client = UsCoEomisContactClient(
            base_url=TEST_BASE_URL, credentials=credentials
        )
        with client.offender_session(offender_id="12345678"):
            client.add_contact(form)

    Every failure raises UsCoContactNoteWritebackError.
    """

    def __init__(
        self,
        *,
        # eOMIS instance to write to, TEST_BASE_URL or PROD_BASE_URL.
        base_url: str,
        # The service account's login.
        credentials: EomisCredentials,
    ) -> None:
        self._eomis = CoServiceAccountClient(
            base_url,
            credentials.username,
            credentials.password,
            proxy=None,
            backoff=_NoBackoff(),
            login_refused=threading.Event(),
        )

    @contextmanager
    def offender_session(self, *, offender_id: str) -> Iterator[None]:
        """Logs in, selects the person with OFFENDERID offender_id, and always logs
        out when the block exits."""
        try:
            with _failures_as(UsCoContactNoteStep.LOGIN, is_save_sent=False):
                self._eomis.login()
            self._select_offender(offender_id)
            yield
        finally:
            self._eomis.logout()

    def _select_offender(self, offender_id: str) -> None:
        """Selects the person. Raises without chaining the cause, whose message or
        request URL holds the OFFENDERID."""
        category: UsCoContactNoteFailureCategory | None = None
        try:
            self._eomis.select_offender(offender_id)
        except (
            EomisRunMustStop,
            EomisSessionExpired,
            requests.RequestException,
        ):
            category = UsCoContactNoteFailureCategory.EOMIS_UNAVAILABLE
        except RuntimeError:
            # The shared client raises a plain RuntimeError when eOMIS selects
            # someone other than offender_id.
            category = UsCoContactNoteFailureCategory.UNEXPECTED_PAGE
        if category is not None:
            raise UsCoContactNoteWritebackError(
                step=UsCoContactNoteStep.SELECT_OFFENDER, category=category
            )

    def add_contact(self, form: UsCoSupervisionContactForm) -> bool:
        """Saves form as a new Supervision Contact for the selected person, and
        checks that eOMIS holds it as posted. Returns True when this save added
        the contact, and False when eOMIS already held the same contact, as after
        a retry of a save that succeeded.

        The check reads the contact back rather than trusting the save response.
        eOMIS answers a save with the contacts listing, which in training showed
        both the success message and a message that a contact 10 seconds after
        the posted time "no longer exists". eOMIS holds at most one contact per
        person, date and time, and answers a save at a taken date and time
        without the success message. Either way, the check returns to the
        listing, opens the detail page of the contact at the posted date and time,
        and requires it to hold the posted values and note, so a different
        contact at that time fails.
        """
        save_payload = self.prepare_contact_save(form)
        with _failures_as(UsCoContactNoteStep.SAVE_CONTACT, is_save_sent=True):
            saved = self._eomis.post_write(
                [*save_payload.fields, (_UUID_FIELD, self._eomis.uuid)],
                referer=save_payload.referer,
            )
        with _failures_as(UsCoContactNoteStep.CHECK_SAVED_CONTACT, is_save_sent=True):
            is_contact_added = SAVE_SUCCESS_MARKER in saved.text
            # After a refused save, eOMIS answers a detail request with the failed
            # add form until the screen is left, as a person would by going back
            # to the listing.
            self._eomis.browse(CONTACT_LISTING_BROWSE_PARAMS)
            detail_html = self._eomis.browse(
                {
                    "task": CONTACT_SCREEN_TASK,
                    "option": CONTACT_DETAIL_OPTION,
                    _CONTACT_DATE_FIELD: form.contact_date,
                    _CONTACT_TIME_FIELD: form.contact_time,
                    "scrollTop": "0",
                }
            )
            _check_contact_detail(detail_html=detail_html, form=form)
        if not is_contact_added:
            logging.info(
                "US_CO contact note: eOMIS already held this contact; nothing new "
                "was saved"
            )
            return False
        logging.info("US_CO contact note: eOMIS saved the contact")
        return True

    def prepare_contact_save(
        self, form: UsCoSupervisionContactForm
    ) -> UsCoContactSavePayload:
        """Returns the save add_contact would post for form, without posting it.

        Opens the contacts listing, opens the add form (prepareToAdd), chooses
        form's contact location (contactTypeChosen) and adds each contact code
        (refreshSubextensions). eOMIS only renders a page for each, so nothing is
        written; the save that follows them is the only write.
        """
        with _failures_as(UsCoContactNoteStep.OPEN_CONTACT_LISTING, is_save_sent=False):
            listing_query = urlencode(
                {**CONTACT_LISTING_BROWSE_PARAMS, _UUID_FIELD: self._eomis.uuid}
            )
            listing_url = f"{self._eomis.controller_url}?{listing_query}"
            listing_html = self._eomis.browse(CONTACT_LISTING_BROWSE_PARAMS)

        with _failures_as(UsCoContactNoteStep.PREPARE_TO_ADD, is_save_sent=False):
            add_form = self._post_form(
                page_html=listing_html,
                values={"option": PREPARE_TO_ADD_OPTION},
                referer=listing_url,
                fields_after_uuid=[],
            )
            _check_is_add_form(add_form.text)

        with _failures_as(
            UsCoContactNoteStep.CHOOSE_CONTACT_LOCATION, is_save_sent=False
        ):
            location_form = self._post_form(
                page_html=add_form.text,
                values={**form.form_values, "option": CONTACT_TYPE_CHOSEN_OPTION},
                referer=add_form.url,
                fields_after_uuid=[],
            )
            _check_is_add_form(location_form.text)
            if input_values(location_form.text)[_CONTACT_TYPE_FIELD] != (
                form.contact_location.value
            ):
                raise UnexpectedContactScreenPage(
                    "Form came back with another contact location"
                )
            _check_dropdowns_offer(page_html=location_form.text, form=form)

        codes_form = location_form
        with _failures_as(UsCoContactNoteStep.ADD_CONTACT_CODES, is_save_sent=False):
            for slot, subextension in enumerate(form.contact_codes):
                codes_form = self._add_contact_code(
                    codes_form=codes_form,
                    form=form,
                    subextension=subextension,
                    slot=slot,
                )

        with _failures_as(UsCoContactNoteStep.SAVE_CONTACT, is_save_sent=False):
            save_values = {
                **form.form_values,
                **form.contact_code_form_values(slot_count=len(form.contact_codes)),
                "option": ADD_AND_PREPARE_TO_UPDATE_OPTION,
            }
            save_payload = _apply_screen_rules(
                _with_values(browser_form_payload(codes_form.text), save_values)
            )
            _check_fields_appear_once(
                payload=save_payload,
                field_names={*save_values, *_NAMED_PARTICIPANT_FIELDS},
            )
            return UsCoContactSavePayload(fields=save_payload, referer=codes_form.url)

    def _add_contact_code(
        self,
        *,
        codes_form: requests.Response,
        form: UsCoSupervisionContactForm,
        subextension: UsCoContactCodeSubextension,
        slot: int,
    ) -> requests.Response:
        """Adds subextension, form's contact code in slot, to codes_form, the add
        form holding the codes in earlier slots, and returns eOMIS's answer: the add
        form with this code's fields as well.

        Posts codes_form with option=refreshSubextensions, the code chosen in the
        slot's empty select and our values in the earlier codes' fields, as the
        screen's JavaScript does when a person chooses a code. eOMIS adds only the
        code the request names after the uuid.
        """
        code = subextension.code
        _check_selects_offer(
            page_html=codes_form.text,
            posted_values={empty_code_select_field_name(slot): code.value},
        )
        refreshed = self._post_form(
            page_html=codes_form.text,
            values={
                **form.form_values,
                **form.contact_code_form_values(slot_count=slot),
                empty_code_select_field_name(slot): code.value,
                "option": REFRESH_SUBEXTENSIONS_OPTION,
            },
            referer=codes_form.url,
            fields_after_uuid=[
                (_SUBEXTENSION_DETAIL_BEAN_NAME_FIELD, _SUBEXTENSION_DETAIL_BEAN_NAME),
                (_SUBEXTENSION_CODE_TABLE_FIELD, _CONTACT_CODE_TABLE),
                (_SUBEXTENSION_CODE_VALUE_FIELD, code.value),
                (_SUBEXTENSION_CALLED_METHOD_FIELD, _SUBEXTENSION_CALLED_METHOD),
            ],
        )
        _check_is_add_form(refreshed.text)
        added_select = code_select_field_name(slot=slot, code=code)
        if input_values(refreshed.text).get(added_select) != code.value:
            raise UnexpectedContactScreenPage(
                f"Form came back without code [{code.value}] in slot [{slot}]"
            )
        field_names = {name for name, _ in browser_form_payload(refreshed.text)}
        missing = sorted(
            {
                *subextension.form_values(slot),
                code_field_name(slot=slot, code=code, field=REVISION_NUMBER_FIELD),
                empty_code_select_field_name(slot + 1),
            }
            - field_names
        )
        if missing:
            raise UnexpectedContactScreenPage(
                f"Form came back after adding code [{code.value}] without fields "
                f"{missing}"
            )
        _check_selects_offer(
            page_html=refreshed.text, posted_values=subextension.select_values(slot)
        )
        return refreshed

    def _post_form(
        self,
        *,
        page_html: str,
        values: dict[str, str],
        referer: str,
        fields_after_uuid: list[tuple[str, str]],
    ) -> requests.Response:
        """Posts the form on page_html as a browser would, with values filled in,
        then the session uuid, then fields_after_uuid."""
        payload = _with_values(browser_form_payload(page_html), values)
        return self._eomis.post_write(
            [*payload, (_UUID_FIELD, self._eomis.uuid), *fields_after_uuid],
            referer=referer,
        )


def _check_is_add_form(page_html: str) -> None:
    """Raises UnexpectedContactScreenPage unless page_html is the PPSS034B form in add mode."""
    soup = BeautifulSoup(page_html, "html.parser")
    title = soup.find("title")
    if not isinstance(title, Tag) or title.get_text(strip=True) != CONTACT_FORM_TITLE:
        raise UnexpectedContactScreenPage("Page is not the Supervision Contact form")
    if input_values(page_html).get("mode") != "add":
        raise UnexpectedContactScreenPage("Supervision Contact form is not in add mode")


def _check_dropdowns_offer(*, page_html: str, form: UsCoSupervisionContactForm) -> None:
    """Raises UnexpectedContactScreenPage unless each of the form's dropdowns that
    form fills in (Office, Contact Method and, when set, Employment Status) offers
    the value form posts. The message names the fields, not the values."""
    fields = [_OFFICE_FIELD, _CONTACT_METHOD_FIELD]
    if form.employment_status is not None:
        fields.append(_EMPLOYMENT_STATUS_FIELD)
    form_values = form.form_values
    _check_selects_offer(
        page_html=page_html,
        posted_values={field: form_values[field] for field in fields},
    )


def _check_selects_offer(*, page_html: str, posted_values: dict[str, str]) -> None:
    """Raises UnexpectedContactScreenPage unless the select named by each key of
    posted_values offers that key's value. The message names the fields, not the
    values."""
    soup = BeautifulSoup(page_html, "html.parser")
    missing = []
    for field, posted_value in posted_values.items():
        select = soup.find("select", attrs={"name": field})
        offered = (
            {str(option.get("value", "")) for option in select.find_all("option")}
            if isinstance(select, Tag)
            else set()
        )
        if posted_value not in offered:
            missing.append(field)
    if missing:
        raise UnexpectedContactScreenPage(
            f"Form's dropdowns don't offer the posted value for fields {missing}"
        )


def _check_contact_detail(
    *, detail_html: str, form: UsCoSupervisionContactForm
) -> None:
    """Raises UnexpectedContactScreenPage unless detail_html, a contact's PPSS034B
    detail page, holds what form posted, contact codes included. The message
    names the fields that differ, not their values."""
    saved_values = input_values(detail_html)
    if saved_values.get("mode") != _DETAIL_MODE:
        raise UnexpectedContactScreenPage(
            f"Detail page is in mode [{saved_values.get('mode')}], not "
            f"[{_DETAIL_MODE}]"
        )
    posted_values = form.form_values
    mismatched = sorted(
        posted_field
        for posted_field, saved_field in _SAVED_FIELD_BY_POSTED_FIELD.items()
        if saved_values.get(saved_field) != posted_values[posted_field]
    )
    saved_textareas = _raw_textarea_values(
        page_html=detail_html,
        field_names={
            _CONTACT_COMMENTS_FIELD,
            *(
                name
                for slot, subextension in enumerate(form.contact_codes)
                for name in subextension.detail_textarea_values(slot)
            ),
        },
    )
    # eOMIS writes the stored note into its textarea unescaped, so the raw body is
    # the note as posted.
    if saved_textareas.get(_CONTACT_COMMENTS_FIELD) != form.contact_comments:
        mismatched.append(_CONTACT_COMMENTS_FIELD)
    posted_codes_by_slot = {
        slot: subextension.code.value
        for slot, subextension in enumerate(form.contact_codes)
    }
    if added_codes_by_slot(saved_values) != posted_codes_by_slot:
        mismatched.append(CONTACT_CODES_FIELD)
    for slot, subextension in enumerate(form.contact_codes):
        mismatched.extend(
            name
            for name, posted_value in subextension.detail_input_values(slot).items()
            if saved_values.get(name) != posted_value
        )
        mismatched.extend(
            name
            for name, posted_value in subextension.detail_textarea_values(slot).items()
            if _decoded_code_rich_text(saved_textareas.get(name)) != posted_value
        )
    if mismatched:
        raise UnexpectedContactScreenPage(
            f"Saved contact's detail page differs in fields {mismatched}"
        )


def _raw_textarea_values(*, page_html: str, field_names: set[str]) -> dict[str, str]:
    """Returns the raw body of each textarea on page_html named in field_names,
    keyed by name. Raises UnexpectedContactScreenPage if one of those names
    appears more than once, since the page would then hold two values for one
    field. Textareas with other names are ignored, repeated or not."""
    textareas = [
        (match.group(1), match.group(2))
        for match in _TEXTAREA_RE.finditer(page_html)
        if match.group(1) in field_names
    ]
    name_counts = Counter(name for name, _ in textareas)
    repeated = sorted(name for name, count in name_counts.items() if count > 1)
    if repeated:
        raise UnexpectedContactScreenPage(f"Page repeats textareas {repeated}")
    return dict(textareas)


def _decoded_code_rich_text(raw_body: str | None) -> str | None:
    """Returns a contact code rich-text field as stored, decoded from raw_body,
    its textarea's raw body on the detail page, or None if the page has no such
    textarea. Unlike the note, eOMIS escapes each & in a code's rich text once
    more, so on training a stored <p>A &amp; B</p> arrives as
    <p>A &amp;amp; B</p>."""
    return None if raw_body is None else html.unescape(raw_body)
