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
"""HTTP client that saves case notes in Arizona's ACIS through the ADC portal.

ACIS is an ASP.NET WebForms application. ADCRR publishes it to us only through
the ADC portal, an F5 BIG-IP gateway with its own login, so one insert walks the
same pages a person would, with no browser:

1. POST the portal login form (adcportal.azcorrections.gov/my.policy).
2. GET the ACIS login page through the portal, then POST the ACIS login form.
3. POST the ACIS quick search with the ADC number, which redirects to the
   person's profile page.
4. Follow the profile page's Community Corrections "Add Case Note" link.
5. Submit the case note form as an async (UpdatePanel) postback and check the
   response for ACIS's "saved" message.

Every WebForms POST carries the hidden fields (__VIEWSTATE, __EVENTVALIDATION
and others) from the page it was made on, so each step reads them from the
previous response.
"""
import logging
import os
import re
from enum import Enum
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import attr
import certifi
import requests
from bs4 import BeautifulSoup, Tag
from requests.adapters import HTTPAdapter
from urllib3.util.ssl_ import create_urllib3_context

from recidiviz.case_triage.workflows.writeback import us_az_certs
from recidiviz.common import attr_validators
from recidiviz.utils.types import assert_type

ADC_PORTAL_URL = "https://adcportal.azcorrections.gov/"
_PORTAL_LOGIN_URL = ADC_PORTAL_URL + "my.policy"
_PORTAL_WEBTOP_PATH = "/vdesk/webtop.eui"
_PORTAL_LOGOUT_URL = ADC_PORTAL_URL + "vdesk/hangup.php3"

# ASP.NET treats unrecognized User-Agents (including python-requests') as browsers
# without JavaScript, and does not let them save case notes. This string is exactly what
# Chrome 157 on a Mac sends, so ACIS processes these HTTP requests and responses as though
# they are coming through a Chrome browser.

_BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36"
)
_REQUEST_TIMEOUT_SECONDS = 60

_ACIS_LOGIN_PATH = "Login_mi-ui.aspx?ReturnUrl=%2f"
_ACIS_DASHBOARD_PAGE = "ActionQueueDashboard.aspx"
_ACIS_PROFILE_PAGE = "IntakeInterview.aspx"
_ACIS_CASE_NOTE_PAGE_PATTERN = re.compile(r"OMS_CaseNote\.aspx")
_ACIS_ADD_CASE_NOTE_LINK_TEXT = "Add Case Note"

_QUICK_SEARCH_EVENT_TARGET = "ctl00$quickSearchToAppArea$lbtnQuickSearch"
_QUICK_SEARCH_ADC_NUMBER_FIELD = "ctl00$quickSearchToAppArea$txtAdcNumber"
_QUICK_SEARCH_APP_AREA_FIELD = "ctl00$quickSearchToAppArea$ddlAppAreas"
# The "Inmate Offender Profile" app area, whose side menu links to Add Case Note.
_QUICK_SEARCH_APP_AREA = "DOC_INTAKE_INTERVIEW"

_CASE_NOTE_SAVE_EVENT_TARGET = "ctl00$main$bntSave"
_CASE_NOTE_UPDATE_PANEL = "ctl00$main$UpCaseNote"
# When you click Save in the browser, ACIS doesn't reload the whole page; JavaScript sends
# a background request that refreshes only the case-note section (_CASE_NOTE_UPDATE_PANEL).
# The page's ScriptManager is the ASP.NET component that handles those background requests.
# It adds this field to say which section to refresh and which button caused it:
# "ctl00$main$UpCaseNote|ctl00$main$bntSave".  Without it, ACIS doesn't know a Save happened.
_CASE_NOTE_SCRIPT_MANAGER_FIELD = "ctl00$Scriptmanager1"
_CASE_NOTE_NOTE_TYPE_FIELD = "ctl00$main$ddlNoteType"
_CASE_NOTE_COMMENT_FIELD = "ctl00$main$txtComment"
_CASE_NOTE_CONTACT_CODE_ID_PATTERN = re.compile(r"^ctl00_main_chkListContactcode_\d+$")
# The page's JavaScript flips this from "N" to "Y" once the user edits the form.
_CASE_NOTE_DIRTY_FLAG_FIELD = "ctl00$hfMiMontorIsDirty"
_CASE_NOTE_SAVED_MESSAGE = "The Case note is saved"
CASE_NOTE_MAX_LENGTH = 2000

# ACIS pages are one form containing every button. A browser sends only the clicked button,
# so we leave all buttons out of our request and add the clicked one ourselves.
_NON_SUBMITTED_INPUT_TYPES = frozenset({"submit", "button", "image", "reset", "file"})


class UsAzAcisError(ValueError):
    """Raised when a step of an ACIS case note insert does not land where a browser
    would. Messages never include response bodies, credentials or person data."""


class UsAzAcisEnvironment(Enum):
    """The ACIS deployment that a client writes to. Both are reached through the same
    ADC portal."""

    TRAINING = "TRAINING"
    PRODUCTION = "PRODUCTION"

    @property
    def backend_url(self) -> str:
        """Returns the ACIS URL that the ADC portal forwards to for this environment."""
        if self is UsAzAcisEnvironment.TRAINING:
            return "https://train.aims2.us"
        if self is UsAzAcisEnvironment.PRODUCTION:
            return "https://aims2.us"
        raise ValueError(f"Unexpected ACIS environment: [{self}]")

    @property
    def portal_base_url(self) -> str:
        """Returns the ADC portal URL under which this environment's ACIS pages are
        served. The portal encodes the backend URL in hex in the path, e.g.
        "https://train.aims2.us" becomes /f5-w-68747470733a...7573$$/."""
        return f"{ADC_PORTAL_URL}f5-w-{self.backend_url.encode().hex()}$$/"


@attr.define(frozen=True, kw_only=True)
class UsAzAcisCredentials:
    """Credentials for the two logins an ACIS insert needs."""

    portal_username: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Username for the ADC portal (F5) login."""

    portal_password: str = attr.ib(
        validator=attr_validators.is_non_empty_str, repr=False
    )
    """Password for the ADC portal (F5) login."""

    acis_username: str = attr.ib(validator=attr_validators.is_non_empty_str)
    """Username for the ACIS login of the target environment."""

    acis_password: str = attr.ib(validator=attr_validators.is_non_empty_str, repr=False)
    """Password for the ACIS login of the target environment."""


class _AdcPortalChainCompletingAdapter(HTTPAdapter):
    """Trusts certifi's roots plus the intermediates vendored in us_az_certs. The ADC
    portal does not send the Sectigo intermediate that its certificate is issued
    under, so verification fails without it."""

    def init_poolmanager(self, *args: Any, **kwargs: Any) -> Any:
        context = create_urllib3_context()
        context.load_verify_locations(cafile=certifi.where())
        for pem in sorted(Path(os.path.dirname(us_az_certs.__file__)).glob("*.pem")):
            context.load_verify_locations(cafile=str(pem))
        kwargs["ssl_context"] = context
        return super().init_poolmanager(*args, **kwargs)


def form_fields(*, page_html: str) -> dict[str, str]:
    """Returns the fields a browser would submit from the page's first form before
    any button is clicked: every named, enabled input except buttons, checkboxes and
    radios only when checked, the selected (or first) option of each select, and
    each textarea."""
    form = BeautifulSoup(page_html, "html.parser").find("form")
    if not isinstance(form, Tag):
        raise UsAzAcisError("Expected a <form> on the ACIS page, found none")
    data: dict[str, str] = {}
    for tag in form.find_all("input"):
        name = tag.get("name")
        input_type = (tag.get("type") or "text").lower()
        if (
            not name
            or tag.has_attr("disabled")
            or input_type in _NON_SUBMITTED_INPUT_TYPES
        ):
            continue
        if input_type in ("checkbox", "radio") and not tag.has_attr("checked"):
            continue
        data[name] = tag.get("value", "on" if input_type == "checkbox" else "")
    for tag in form.find_all("select"):
        if not tag.get("name") or tag.has_attr("disabled"):
            continue
        # The first find looks for the chosen option, and the "or" falls back to the
        # first option only when nothing is marked.
        option = tag.find("option", selected=True) or tag.find("option")
        data[tag["name"]] = option.get("value", option.text) if option else ""
    for tag in form.find_all("textarea"):
        if tag.get("name") and not tag.has_attr("disabled"):
            data[tag["name"]] = tag.text
    return data


def _normalize_label(label: str) -> str:
    """Collapses whitespace runs, since some ACIS labels contain double spaces."""
    return " ".join(label.split())


def add_case_note_url(*, profile_page_html: str, profile_page_url: str) -> str:
    """Returns the absolute URL of the Community Corrections "Add Case Note" menu
    link on a person's ACIS profile page."""
    soup = BeautifulSoup(profile_page_html, "html.parser")
    # The portal rewrites "../" in links as "f5-w-doubledot" and adds "f5-h-$$" path
    # markers; a browser undoes both before following a link.
    base_url = profile_page_url.replace("/f5-h-$$", "")
    for link in soup.find_all("a", href=_ACIS_CASE_NOTE_PAGE_PATTERN):
        if _ACIS_ADD_CASE_NOTE_LINK_TEXT in link.get_text():
            return urljoin(base_url, link["href"].replace("f5-w-doubledot", ".."))
    raise UsAzAcisError(
        "ACIS profile page has no Community Corrections "
        f"[{_ACIS_ADD_CASE_NOTE_LINK_TEXT}] link"
    )


def case_note_save_form_data(
    *,
    case_note_page_html: str,
    contact_code_labels: list[str],
    note_type_label: str,
    note_body: str,
) -> dict[str, str]:
    """Returns the async-postback fields that save a case note from the ACIS Add Case
    Note page, checking the contact codes and choosing the note type whose on-page
    labels match the given labels."""
    soup = BeautifulSoup(case_note_page_html, "html.parser")
    data = form_fields(page_html=case_note_page_html)
    # Find every <label> whose "for" looks like a contact code checkbox id (_CASE_NOTE_CONTACT_CODE_ID_PATTERN),
    # and build a lookup from its text to that id, e.g. {"Face to Face": "ctl00_main_chkListContactcode_5", ...}.
    # Labels are normalized (see _normalize_label) so spacing differences don't matter.
    # The number at the end of each ID (_5) is the box's position in the list, not a fixed code.
    # If ACIS adds or reorders codes, the positions shift, and hard-coded names would silently
    # tick the wrong box. Matching on the visible label always ticks the box the officer meant,
    # or fails loudly.
    checkbox_ids_by_label = {
        _normalize_label(label.get_text()): label["for"]
        for label in soup.find_all(
            "label", attrs={"for": _CASE_NOTE_CONTACT_CODE_ID_PATTERN}
        )
    }

    # For each code the officer chose, look up its checkbox id.
    for contact_code_label in contact_code_labels:
        checkbox_id = checkbox_ids_by_label.get(_normalize_label(contact_code_label))
        if checkbox_id is None:
            raise UsAzAcisError(
                f"ACIS case note page has no contact code [{contact_code_label}]. "
                f"Found: {sorted(checkbox_ids_by_label)}"
            )
        checkbox = soup.find("input", id=checkbox_id)
        if not isinstance(checkbox, Tag) or not checkbox.get("name"):
            raise UsAzAcisError(
                f"ACIS contact code [{contact_code_label}] has no checkbox input"
            )
        # Find the checkbox with that id, and read its "name".
        # Set that field to "on" in the request, which is what a browser sends for
        # a ticked box with no value attribute.
        data[assert_type(checkbox["name"], str)] = "on"

    note_type_select = soup.find("select", attrs={"name": _CASE_NOTE_NOTE_TYPE_FIELD})
    if not isinstance(note_type_select, Tag):
        raise UsAzAcisError(
            f"ACIS case note page has no [{_CASE_NOTE_NOTE_TYPE_FIELD}] select"
        )
    note_type_values_by_label = {
        _normalize_label(option.get_text()): option["value"]
        for option in note_type_select.find_all("option")
    }
    note_type_value = note_type_values_by_label.get(_normalize_label(note_type_label))
    if note_type_value is None:
        raise UsAzAcisError(
            f"ACIS case note page has no note type [{note_type_label}]. "
            f"Found: {sorted(note_type_values_by_label)}"
        )
    data[_CASE_NOTE_NOTE_TYPE_FIELD] = note_type_value
    data[_CASE_NOTE_COMMENT_FIELD] = note_body
    data[_CASE_NOTE_DIRTY_FLAG_FIELD] = "Y"

    data[
        _CASE_NOTE_SCRIPT_MANAGER_FIELD
    ] = f"{_CASE_NOTE_UPDATE_PANEL}|{_CASE_NOTE_SAVE_EVENT_TARGET}"
    data["__EVENTTARGET"] = _CASE_NOTE_SAVE_EVENT_TARGET
    data["__EVENTARGUMENT"] = ""
    data["__ASYNCPOST"] = "true"
    return data


class UsAzAcisClient:
    """HTTP client that saves case notes in Arizona's ACIS through the ADC portal."""

    def __init__(
        self,
        *,
        # The ACIS deployment to write to.
        environment: UsAzAcisEnvironment,
        # Logins for the ADC portal and for ACIS in that environment.
        credentials: UsAzAcisCredentials,
    ) -> None:
        self._environment = environment
        self._credentials = credentials

    def insert_case_note(
        self,
        *,
        adc_number: str,
        contact_code_labels: list[str],
        note_type_label: str,
        note_body: str,
    ) -> None:
        """Logs in, saves one case note for the person with adc_number, and logs out.
        contact_code_labels and note_type_label are labels exactly as ACIS shows them
        on the Add Case Note page. Raises UsAzAcisError if any step fails."""
        self._open_case_note_page(
            adc_number=adc_number,
            contact_code_labels=contact_code_labels,
            note_type_label=note_type_label,
            note_body=note_body,
            should_save=True,
        )

    def check_case_note(
        self,
        *,
        adc_number: str,
        contact_code_labels: list[str],
        note_type_label: str,
        note_body: str,
    ) -> None:
        """Runs every step of insert_case_note except the save. Logs in, opens the
        Add Case Note page for the person with adc_number, fills in the form, and logs
        out without clicking Save. Raises UsAzAcisError if any step fails or the page
        lacks one of the labels."""
        self._open_case_note_page(
            adc_number=adc_number,
            contact_code_labels=contact_code_labels,
            note_type_label=note_type_label,
            note_body=note_body,
            should_save=False,
        )

    def _open_case_note_page(
        self,
        *,
        adc_number: str,
        contact_code_labels: list[str],
        note_type_label: str,
        note_body: str,
        should_save: bool,
    ) -> None:
        """Logs in, opens the Add Case Note page for the person with adc_number, fills
        in the form, saves it if should_save, and logs out."""
        if len(note_body) > CASE_NOTE_MAX_LENGTH:
            raise ValueError(
                f"Case note body has [{len(note_body)}] characters; ACIS allows at "
                f"most [{CASE_NOTE_MAX_LENGTH}]"
            )

        session = self._build_session()
        try:
            dashboard = self._log_in(session)
            profile_page = self._search(
                session, dashboard=dashboard, adc_number=adc_number
            )
            case_note_page = self._get(
                session,
                add_case_note_url(
                    profile_page_html=profile_page.text,
                    profile_page_url=profile_page.url,
                ),
            )
            if not should_save:
                case_note_save_form_data(
                    case_note_page_html=case_note_page.text,
                    contact_code_labels=contact_code_labels,
                    note_type_label=note_type_label,
                    note_body=note_body,
                )
                return
            self._save_case_note(
                session,
                case_note_page=case_note_page,
                contact_code_labels=contact_code_labels,
                note_type_label=note_type_label,
                note_body=note_body,
            )
        finally:
            self._log_out(session)

    @staticmethod
    def _build_session() -> requests.Session:
        session = requests.Session()
        session.mount("https://", _AdcPortalChainCompletingAdapter())
        session.headers["User-Agent"] = _BROWSER_USER_AGENT
        session.headers["Accept-Language"] = "en-US,en;q=0.9"
        return session

    @staticmethod
    def _get(session: requests.Session, url: str) -> requests.Response:
        response = session.get(url, timeout=_REQUEST_TIMEOUT_SECONDS)
        response.raise_for_status()
        return response

    @staticmethod
    def _post(
        session: requests.Session,
        url: str,
        *,
        data: dict[str, str],
        headers: dict[str, str] | None = None,
    ) -> requests.Response:
        response = session.post(
            url, data=data, headers=headers, timeout=_REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        return response

    def _log_in(self, session: requests.Session) -> requests.Response:
        """Logs in to the ADC portal and then ACIS, and returns the ACIS dashboard."""
        self._get(session, ADC_PORTAL_URL)
        webtop = self._post(
            session,
            _PORTAL_LOGIN_URL,
            data={
                "username": self._credentials.portal_username,
                "password": self._credentials.portal_password,
            },
        )
        if _PORTAL_WEBTOP_PATH not in webtop.url:
            raise UsAzAcisError(
                "ADC portal login did not reach the webtop. Check the "
                "portal credentials."
            )

        login_page = self._get(
            session, self._environment.portal_base_url + _ACIS_LOGIN_PATH
        )
        login_data = form_fields(page_html=login_page.text)
        login_data["txtUsername"] = self._credentials.acis_username
        login_data["txtPassword"] = self._credentials.acis_password
        login_button = BeautifulSoup(login_page.text, "html.parser").find(
            "input", attrs={"name": "btnLogin"}
        )
        login_data["btnLogin"] = (
            assert_type(login_button.get("value", ""), str)
            if isinstance(login_button, Tag)
            else ""
        )
        dashboard = self._post(session, login_page.url, data=login_data)
        if _ACIS_DASHBOARD_PAGE not in dashboard.url:
            raise UsAzAcisError(
                f"ACIS {self._environment.value} login did not reach "
                f"[{_ACIS_DASHBOARD_PAGE}]. Check the ACIS credentials."
            )
        return dashboard

    def _search(
        self,
        session: requests.Session,
        *,
        dashboard: requests.Response,
        adc_number: str,
    ) -> requests.Response:
        """Runs the ACIS quick search for adc_number and returns the profile page."""
        search_data = form_fields(page_html=dashboard.text)
        search_data[_QUICK_SEARCH_ADC_NUMBER_FIELD] = adc_number
        search_data[_QUICK_SEARCH_APP_AREA_FIELD] = _QUICK_SEARCH_APP_AREA
        search_data["__EVENTTARGET"] = _QUICK_SEARCH_EVENT_TARGET
        search_data["__EVENTARGUMENT"] = ""
        profile_page = self._post(session, dashboard.url, data=search_data)
        if _ACIS_PROFILE_PAGE not in profile_page.url:
            raise UsAzAcisError(
                f"ACIS quick search did not reach [{_ACIS_PROFILE_PAGE}]. The ADC "
                "number may not exist in this ACIS environment."
            )
        return profile_page

    def _save_case_note(
        self,
        session: requests.Session,
        *,
        case_note_page: requests.Response,
        contact_code_labels: list[str],
        note_type_label: str,
        note_body: str,
    ) -> None:
        """Submits the Add Case Note form and raises unless ACIS confirms the save."""
        save_data = case_note_save_form_data(
            case_note_page_html=case_note_page.text,
            contact_code_labels=contact_code_labels,
            note_type_label=note_type_label,
            note_body=note_body,
        )
        # The portal's in-browser rewriting appends these markers to AJAX calls.
        save_url = (
            f"{case_note_page.url};F5_origin="
            f"{self._environment.backend_url.encode().hex()}&F5CH=I"
        )
        response = self._post(
            session,
            save_url,
            data=save_data,
            headers={
                "X-MicrosoftAjax": "Delta=true",
                "X-Requested-With": "XMLHttpRequest",
                "Origin": ADC_PORTAL_URL.rstrip("/"),
                "Referer": case_note_page.url,
            },
        )
        if _CASE_NOTE_SAVED_MESSAGE not in response.text:
            redirect = re.search(r"\|pageRedirect\|\|([^|?]*)", response.text)
            raise UsAzAcisError(
                f"ACIS did not confirm the case note save with "
                f"[{_CASE_NOTE_SAVED_MESSAGE}]. Redirected to: "
                f"[{redirect.group(1) if redirect else None}]"
            )

    @staticmethod
    def _log_out(session: requests.Session) -> None:
        """Ends the portal session. Failures are logged rather than raised so they
        never mask the result of the insert."""
        try:
            session.get(_PORTAL_LOGOUT_URL, timeout=_REQUEST_TIMEOUT_SECONDS)
        except requests.RequestException as e:
            # The insert already succeeded or failed; a logout failure only leaves a
            # portal session to time out.
            logging.warning("ADC portal logout failed: %s", type(e).__name__)
