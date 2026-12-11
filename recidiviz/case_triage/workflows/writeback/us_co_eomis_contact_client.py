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
5. POST that form with option=addAndPrepareToUpdate to save, and check the
   response for eOMIS's success message.
6. GET the detail page (option=detail) of the contact at the posted date and
   time, and check it holds our values and our note.
7. Log out.

Every POST sends the previous page's form the way a browser serializes it, with
our values filled in, followed by the session uuid.
"""
import html
import logging
import re
import threading
import unicodedata
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from urllib.parse import urlencode

import attr
import requests
from bs4 import BeautifulSoup, Tag

from recidiviz.case_triage.workflows.writeback.us_co_contact_codes import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteFailureCategory,
    UsCoContactNoteStep,
    UsCoContactNoteWritebackError,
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

# eOMIS echoes the stored comment into the textarea unescaped, so its raw body is
# what we posted; parsing it as HTML would turn the <p> into a tag and &amp; into &.
_CONTACT_COMMENTS_TEXTAREA_RE = re.compile(
    r"<textarea\b[^>]*\bname=['\"]contactComments['\"][^>]*>(.*?)</textarea>",
    re.DOTALL | re.IGNORECASE,
)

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
_UUID_FIELD = "uuid"

# Save fields whose values are eOMIS codes or counts, so they may be printed.
# Every other field may hold the note, a PARTYID, the OFFENDERID or the session
# uuid.
SAVE_FIELDS_SAFE_TO_PRINT = frozenset(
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

_NON_SUBMITTED_INPUT_TYPES = frozenset({"submit", "button", "image", "reset", "file"})

_ASCII_REPLACEMENTS = str.maketrans(
    {
        "‐": "-",
        "‑": "-",
        "‒": "-",
        "–": "-",
        "—": "-",
        "―": "-",
        "−": "-",
        "‘": "'",
        "’": "'",
        "‚": "'",
        "‛": "'",
        "′": "'",
        "“": '"',
        "”": '"',
        "„": '"',
        "‟": '"',
        "″": '"',
        " ": "\n",
        " ": "\n",
    }
)
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")
# How the screen's editor posts a blank line.
_BLANK_COMMENT_PARAGRAPH = "<p><br></p>"


def format_contact_comments(*, note_body: str, author_line: str) -> str:
    """Returns the contactComments value for a note and the author line that
    follows it, in the form the screen's own editor posts: ASCII only, &, < and >
    HTML-escaped, each line its own <p> paragraph, and each blank line a
    <p><br></p>.

    For example, a note_body of "Paid 50% + fees & fines.\n\nCafé – next week" and
    an author_line of "\n\nEntered via Recidiviz by J. Smith" give:

        <p>Paid 50% + fees &amp; fines.</p><p><br></p><p>Cafe - next week</p>
        <p><br></p><p>Entered via Recidiviz by J. Smith</p>

    with no line break between paragraphs. eOMIS stores the value exactly as
    posted, and its contacts listing shows a line break inside one <p> as a
    space. Characters with no ASCII equivalent (an emoji, say) become "?" rather
    than vanishing.
    """
    lines = _LINE_BREAK_RE.split(
        _escape_comment_text(note_body.strip() + author_line).strip()
    )
    return "".join(
        f"<p>{line}</p>" if line.strip() else _BLANK_COMMENT_PARAGRAPH for line in lines
    )


def _escape_comment_text(text: str) -> str:
    """Returns text transliterated to ASCII, with &, < and > HTML-escaped."""
    decomposed = unicodedata.normalize("NFKD", text.translate(_ASCII_REPLACEMENTS))
    ascii_text = "".join(
        character
        if character.isascii()
        else ("" if unicodedata.combining(character) else "?")
        for character in decomposed
    )
    return html.escape(ascii_text, quote=False)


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
            "contactComments": self.contact_comments,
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

        Opens the contacts listing, opens the add form (prepareToAdd) and chooses
        form's contact location (contactTypeChosen). eOMIS only renders a page for
        each, so nothing is written; the save that follows them is the only write.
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
            )
            _check_is_add_form(add_form.text)

        with _failures_as(
            UsCoContactNoteStep.CHOOSE_CONTACT_LOCATION, is_save_sent=False
        ):
            location_form = self._post_form(
                page_html=add_form.text,
                values={**form.form_values, "option": CONTACT_TYPE_CHOSEN_OPTION},
                referer=add_form.url,
            )
            _check_is_add_form(location_form.text)
            if input_values(location_form.text)[_CONTACT_TYPE_FIELD] != (
                form.contact_location.value
            ):
                raise UnexpectedContactScreenPage(
                    "Form came back with another contact location"
                )
            _check_dropdowns_offer(page_html=location_form.text, form=form)

        with _failures_as(UsCoContactNoteStep.SAVE_CONTACT, is_save_sent=False):
            save_values = {
                **form.form_values,
                "option": ADD_AND_PREPARE_TO_UPDATE_OPTION,
            }
            save_payload = _apply_screen_rules(
                _with_values(browser_form_payload(location_form.text), save_values)
            )
            _check_fields_appear_once(
                payload=save_payload,
                field_names={*save_values, *_NAMED_PARTICIPANT_FIELDS},
            )
            return UsCoContactSavePayload(
                fields=save_payload, referer=location_form.url
            )

    def _post_form(
        self, *, page_html: str, values: dict[str, str], referer: str
    ) -> requests.Response:
        """Posts the form on page_html as a browser would, with values filled in."""
        payload = _with_values(browser_form_payload(page_html), values)
        return self._eomis.post_write(
            [*payload, (_UUID_FIELD, self._eomis.uuid)], referer=referer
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
    soup = BeautifulSoup(page_html, "html.parser")
    posted_values = form.form_values
    fields = [_OFFICE_FIELD, _CONTACT_METHOD_FIELD]
    if form.employment_status is not None:
        fields.append(_EMPLOYMENT_STATUS_FIELD)
    missing = []
    for field in fields:
        select = soup.find("select", attrs={"name": field})
        offered = (
            {str(option.get("value", "")) for option in select.find_all("option")}
            if isinstance(select, Tag)
            else set()
        )
        if posted_values[field] not in offered:
            missing.append(field)
    if missing:
        raise UnexpectedContactScreenPage(
            f"Form's dropdowns don't offer the posted value for fields {missing}"
        )


def _check_contact_detail(
    *, detail_html: str, form: UsCoSupervisionContactForm
) -> None:
    """Raises UnexpectedContactScreenPage unless detail_html, a contact's PPSS034B
    detail page, holds what form posted."""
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
    comments = _CONTACT_COMMENTS_TEXTAREA_RE.search(detail_html)
    if comments is None or comments.group(1) != form.contact_comments:
        mismatched.append("contactComments")
    if mismatched:
        raise UnexpectedContactScreenPage(
            f"Saved contact's detail page differs in fields {mismatched}"
        )
