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
"""Tests for UsCoEomisContactClient and UsCoSupervisionContactForm."""
from collections.abc import Callable
from datetime import date, datetime, timezone
from unittest import TestCase, mock
from urllib.parse import parse_qs, parse_qsl, urlparse

import attr
import requests
import responses
from requests import PreparedRequest

from recidiviz.case_triage.workflows.writeback.us_co_contact_code_subextension import (
    UsCoContactCodeSubextension,
)
from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_contact_client import (
    UsCoContactSavePayload,
    UsCoEomisContactClient,
    UsCoSupervisionContactForm,
    format_contact_comments,
    is_save_field_safe_to_print,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
    UsCoEmploymentVerificationType,
    UsCoEquipmentStatus,
)
from recidiviz.tests.eomis.us_co.fake_eomis import (
    FAKE_CONTACT_UUID,
    FakeContactCode,
    FakeContactRow,
    contact_detail_html,
    contact_form_html,
    contact_form_refresh_answer_html,
    contact_listing_html,
    contact_save_response_html,
    fake_credentials,
)

BASE_URL = "https://eomis.example.test"
CONTROLLER_URL = BASE_URL + "/eomis/servlet/com.marquis.eomis.EomisControllerServlet"
LOGIN_DISPATCH_URL = BASE_URL + "/eomis/login/dispatch"
LOGIN_HANDLER_URL = BASE_URL + "/eomis/servlet/com.marquis.eomis.LoginHandler"
# post_write's cachebuster, with the client's clock fixed at 1893456000 s.
POST_URL = CONTROLLER_URL + "?cachebuster=1893456000000-0"
LOGOUT_URL = LOGIN_HANDLER_URL + "?option=logoffSystem"
BROWSE_URL = (
    CONTROLLER_URL + "?task=ClientSupervisionContactServlet&option=browse"
    "&_fromMenu=Y&offenderInfo=Y&IO_NAME=PPSS034A&TC=0&fromMenu=Y"
    "&uuid=11111111-2222-4333-8444-555555555555"
)

OFFENDER_ID = "99999999"

# The newest four of the fake person's six contacts, as the listing's first page
# shows them.
LISTING_PAGE_ONE_ROWS = [
    FakeContactRow(
        contact_date="03/14/2030",
        contact_time="14:30:00",
        notes_html=(
            "<p>Met at the office.</p><p><br></p>"
            "<p>Entered via Recidiviz by A. Officer</p>"
        ),
    ),
    FakeContactRow(
        contact_date="03/14/2030",
        contact_time="09:15:00",
        notes_html="<p>Phone check-in, no concerns.</p>",
    ),
    FakeContactRow(
        contact_date="03/12/2030",
        contact_time="16:00:00",
        notes_html=(
            "<table style='display:table'><tbody><tr><td><b>Contact Code(s):</b>"
            "</td><td>901 - TEST CODE ONE</td><td></td><td></td></tr></tbody>"
            "</table><p>Home visit completed.</p>"
        ),
    ),
    FakeContactRow(
        contact_date="03/11/2030",
        contact_time="08:45:00",
        notes_html="<p>Drug test scheduled.</p>",
    ),
]
NOTE_BODY = "Paid 50% + fees & fines <on time>.\n\nCafé – next visit in two weeks."
AUTHOR_LINE = "\n\nEntered via Recidiviz by A. Officer"
EXPECTED_CONTACT_COMMENTS = (
    "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
    "<p>Cafe - next visit in two weeks.</p><p><br></p>"
    "<p>Entered via Recidiviz by A. Officer</p>"
)

FORM = UsCoSupervisionContactForm.build(
    contact_date_time=datetime(2030, 3, 15, 14, 5, 9),
    contact_office_party_id="900000102",
    contact_staff_party_id="900000301",
    contact_location=UsCoContactLocation.OFFICE,
    contact_method=UsCoContactMethod.OFFENDER_FTF,
    contact_duration_minutes=30,
    employment_status=UsCoEmploymentStatus.FULL_TIME,
    contact_codes=[],
    note_body=NOTE_BODY,
    author_line=AUTHOR_LINE,
)

# FORM's contact as the listing shows it once eOMIS has saved it.
SAVED_ROW = FakeContactRow(
    contact_date="03/15/2030",
    contact_time="14:05:09",
    notes_html=EXPECTED_CONTACT_COMMENTS,
)

# What eOMIS answers the save of FORM with, as training answered a save that
# succeeded: the listing, the success message, and a message that a contact 10
# seconds after the posted time no longer exists.
SAVE_RESPONSE_PAGE = contact_save_response_html(
    [SAVED_ROW, *LISTING_PAGE_ONE_ROWS],
    total_rows=7,
    missing_contact_date="03/15/2030",
    missing_contact_time="14:05:19",
    shows_success_message=True,
)

# FORM's contact as its detail page shows it once eOMIS has saved it.
DETAIL_PAGE = contact_detail_html(
    contact_date="03/15/2030",
    contact_time="14:05:09",
    contact_time_display="02:05:09 PM",
    contact_office="900000102",
    contact_staff="900000301",
    contact_type="OV2",
    contact_method="2",
    contact_duration="30",
    employment_status="A",
    contact_codes=[],
    contact_comments=EXPECTED_CONTACT_COMMENTS,
)

# Production's session-lost and maintenance pages, as in co_client_test.
SESSION_LOST_PAGE = (
    "<html><head><title>Error</title></head><body>"
    "<script type=\"text/javascript\"> window.top.addMessage('danger', "
    "'<h4>Application Error</h4>' + '<p>The\\x20user\\x20session\\x20on"
    "\\x20the\\x20web\\x20server\\x20no\\x20longer\\x20exists,\\x20possibly"
    "\\x20due\\x20to\\x20a\\x20lack\\x20of\\x20activity.</p>'); </script>"
    "</body></html>"
)
MAINTENANCE_PAGE = (
    "<!doctype html><html><head><title>Site Maintenance</title></head><body>"
    "<h1>Scheduled Maintenance</h1></body></html>"
)

# A page, the pages for successive requests (the last repeating), or a function
# of the request's form body that returns the page.
_Pages = str | list[str] | Callable[[list[tuple[str, str]]], str]

# Every page one contact note write reads, keyed by the option that requests it.
PAGES_BY_OPTION: dict[str, _Pages] = {
    "browse": contact_listing_html(
        LISTING_PAGE_ONE_ROWS, total_rows=6, is_entire_list=False
    ),
    "prepareToAdd": contact_form_html(
        contact_type="", revision_number=None, contact_codes=[]
    ),
    "contactTypeChosen": contact_form_html(
        contact_type="OV2", revision_number="2499", contact_codes=[]
    ),
    "refreshSubextensions": contact_form_refresh_answer_html,
    "addAndPrepareToUpdate": SAVE_RESPONSE_PAGE,
    "detail": DETAIL_PAGE,
}


def _form_body(request: PreparedRequest) -> list[tuple[str, str]]:
    body = request.body
    if isinstance(body, bytes):
        body = body.decode()
    return parse_qsl(str(body or ""), keep_blank_values=True)


class _FakeContactScreens:
    """Answers the requests of one contact note write against fake eOMIS pages,
    and records each request as (method, URL, form body)."""

    def __init__(
        self,
        mock_responses: responses.RequestsMock,
        *,
        pages_by_option: dict[str, _Pages],
        timed_out_options: frozenset[str],
        selected_offender_id: str,
        refuses_login: bool,
    ) -> None:
        self._pages_by_option = {
            option: list(pages) if isinstance(pages, list) else pages
            for option, pages in pages_by_option.items()
        }
        self._timed_out_options = timed_out_options
        self._selected_offender_id = selected_offender_id
        self._refuses_login = refuses_login
        mock_responses.add_callback(
            responses.GET, LOGIN_DISPATCH_URL, callback=self._answer
        )
        mock_responses.add_callback(
            responses.POST, LOGIN_HANDLER_URL, callback=self._answer
        )
        mock_responses.add_callback(
            responses.GET, CONTROLLER_URL, callback=self._answer
        )
        mock_responses.add_callback(
            responses.POST, CONTROLLER_URL, callback=self._answer
        )
        self.requests: list[tuple[str, str, list[tuple[str, str]]]] = []

    def _answer(self, request: PreparedRequest) -> tuple[int, dict[str, str], str]:
        """Returns the status, headers and page eOMIS would answer request with,
        serving an option's pages in order when it has several."""
        url = str(request.url)
        method = str(request.method)
        body = _form_body(request)
        self.requests.append((method, url, body))
        query = {
            key: values[0] for key, values in parse_qs(urlparse(url).query).items()
        }
        option = dict(body).get("option") or query.get("option", "")
        if option in self._timed_out_options:
            raise requests.Timeout()
        if url == LOGIN_DISPATCH_URL or option == "logoffSystem":
            return 200, {}, "<html></html>"
        if url == LOGIN_HANDLER_URL:
            page = (
                "" if self._refuses_login else f'<a href="?uuid={FAKE_CONTACT_UUID}">'
            )
            return 200, {}, f"<html>{page}</html>"
        if query.get("task") == "InmateSynopsisServlet":
            return 200, {}, f'<a href="?uuid={FAKE_CONTACT_UUID}">selected</a>'
        if query.get("task") == "HeaderServlet":
            return (
                200,
                {},
                f"<span id='profile-pid'>{self._selected_offender_id}</span>",
            )
        pages = self._pages_by_option[option]
        if isinstance(pages, list):
            page = pages.pop(0) if len(pages) > 1 else pages[0]
        elif isinstance(pages, str):
            page = pages
        else:
            page = pages(body)
        return 200, {"Content-Type": "text/html"}, page


class TestUsCoSupervisionContactForm(TestCase):
    """Tests for UsCoSupervisionContactForm and format_contact_comments."""

    def test_form_values(self) -> None:
        self.assertEqual(
            {
                "contactDate": "03/15/2030",
                "contactDateDATE": "03/15/2030",
                "contactTimeDisplay": "02:05:09 PM",
                "contactTimePREV": "02:05:09 PM",
                "contactTime": "14:05:09",
                "contactOffice": "900000102",
                "contactStaff": "900000301",
                "contactType": "OV2",
                "contactMethod": "2",
                "numCollateral": "0",
                "contactDuration": "30",
                "employmentStatus": "A",
                "contactComments": (
                    "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
                    "<p>Cafe - next visit in two weeks.</p><p><br></p>"
                    "<p>Entered via Recidiviz by A. Officer</p>"
                ),
            },
            FORM.form_values,
        )

    def test_form_values_leave_employment_status_blank_when_none(self) -> None:
        form = UsCoSupervisionContactForm.build(
            contact_date_time=datetime(2030, 3, 15, 14, 5, 9),
            contact_office_party_id="900000102",
            contact_staff_party_id="900000301",
            contact_location=UsCoContactLocation.VIDEO_VISIT,
            contact_method=UsCoContactMethod.OFFENDER_PHONE,
            contact_duration_minutes=15,
            employment_status=None,
            contact_codes=[],
            note_body="Checked in by video.",
            author_line="\n\nEntered via Recidiviz",
        )
        self.assertEqual("", form.form_values["employmentStatus"])

    def test_times_after_midnight_display_as_twelve_am(self) -> None:
        form = UsCoSupervisionContactForm.build(
            contact_date_time=datetime(2030, 3, 15, 0, 15, 0),
            contact_office_party_id="900000102",
            contact_staff_party_id="900000301",
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=None,
            contact_codes=[],
            note_body="Late check-in.",
            author_line="\n\nEntered via Recidiviz",
        )
        self.assertEqual(
            ("03/15/2030", "00:15:00", "12:15:00 AM"),
            (form.contact_date, form.contact_time, form.contact_time_display),
        )

    def test_contact_time_drops_a_fraction_of_a_second(self) -> None:
        form = UsCoSupervisionContactForm.build(
            contact_date_time=datetime(2030, 3, 15, 14, 5, 9, 250000),
            contact_office_party_id="900000102",
            contact_staff_party_id="900000301",
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=None,
            contact_codes=[],
            note_body="Routine check-in.",
            author_line="\n\nEntered via Recidiviz",
        )
        self.assertEqual("14:05:09", form.contact_time)

    def test_colorado_local_time_is_posted_unshifted_on_fall_back_day(self) -> None:
        """1:30 AM happens twice in Denver on 2026-11-01. eOMIS stores local wall
        time with no offset, so the client posts the time as given."""
        form = UsCoSupervisionContactForm.build(
            contact_date_time=datetime(2026, 11, 1, 1, 30, 0),
            contact_office_party_id="900000102",
            contact_staff_party_id="900000301",
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=None,
            contact_codes=[],
            note_body="Overnight check-in.",
            author_line="\n\nEntered via Recidiviz",
        )
        self.assertEqual(
            ("11/01/2026", "01:30:00", "01:30:00 AM"),
            (form.contact_date, form.contact_time, form.contact_time_display),
        )

    def test_colorado_local_time_is_posted_unshifted_on_spring_forward_day(
        self,
    ) -> None:
        """Denver clocks jump from 2:00 to 3:00 AM on 2026-03-08."""
        form = UsCoSupervisionContactForm.build(
            contact_date_time=datetime(2026, 3, 8, 3, 0, 0),
            contact_office_party_id="900000102",
            contact_staff_party_id="900000301",
            contact_location=UsCoContactLocation.OFFICE,
            contact_method=UsCoContactMethod.OFFENDER_FTF,
            contact_duration_minutes=30,
            employment_status=None,
            contact_codes=[],
            note_body="Early check-in.",
            author_line="\n\nEntered via Recidiviz",
        )
        self.assertEqual(
            ("03/08/2026", "03:00:00", "03:00:00 AM"),
            (form.contact_date, form.contact_time, form.contact_time_display),
        )

    def test_time_zone_aware_contact_time_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Field \[contact_date_time\] on \[UsCoSupervisionContactForm\] must be "
            r"a datetime with no time zone\. Found type \[<class 'datetime\.datetime'>\]\.$",
        ):
            UsCoSupervisionContactForm.build(
                contact_date_time=datetime(2030, 3, 15, 21, 5, 9, tzinfo=timezone.utc),
                contact_office_party_id="900000102",
                contact_staff_party_id="900000301",
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                contact_codes=[],
                note_body="Met at the office.",
                author_line="\n\nEntered via Recidiviz",
            )

    def test_non_numeric_party_id_raises_without_the_value(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Field \[contact_staff_party_id\] on \[UsCoSupervisionContactForm\] "
            r"must be a non-empty string of ASCII digits\.$",
        ):
            UsCoSupervisionContactForm.build(
                contact_date_time=datetime(2030, 3, 15, 14, 5, 9),
                contact_office_party_id="900000102",
                contact_staff_party_id="OFFICER1",
                contact_location=UsCoContactLocation.OFFICE,
                contact_method=UsCoContactMethod.OFFENDER_FTF,
                contact_duration_minutes=30,
                employment_status=None,
                contact_codes=[],
                note_body="Met at the office.",
                author_line="\n\nEntered via Recidiviz",
            )

    def test_comments_escape_transliterate_and_keep_blank_lines(self) -> None:
        self.assertEqual(
            "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
            "<p>Cafe - next visit in two weeks.</p><p><br></p>"
            "<p>Entered via Recidiviz by A. Officer</p>",
            format_contact_comments(
                note_body="Paid 50% + fees & fines <on time>.\n\n"
                "Café – next visit in two weeks.",
                author_line="\n\nEntered via Recidiviz by A. Officer",
            ),
        )

    def test_comments_straighten_quotes_and_mark_untransliterable_characters(
        self,
    ) -> None:
        self.assertEqual(
            '<p>He said "I\'ll be there" - and was ?</p>'
            "<p>Next: Jose</p><p><br></p>"
            "<p>Entered via Recidiviz by Zoe Officer</p>",
            format_contact_comments(
                note_body="  He said “I’ll be there” — and was 👍\r\nNext: José\n",
                author_line="\n\nEntered via Recidiviz by Zoë Officer",
            ),
        )

    def test_comments_give_each_blank_line_its_own_paragraph(self) -> None:
        self.assertEqual(
            "<p>Called the employer.</p><p><br></p><p><br></p>"
            "<p>Verified hours.</p><p><br></p>"
            "<p>Entered via Recidiviz</p>",
            format_contact_comments(
                note_body="Called the employer.\n\n  \nVerified hours.",
                author_line="\n\nEntered via Recidiviz",
            ),
        )


class _ContactClientTestCase(TestCase):
    """Serves a UsCoEomisContactClient synthetic PPSS034 pages. Holds no tests."""

    def setUp(self) -> None:
        self.mock_responses = responses.RequestsMock(
            assert_all_requests_are_fired=False
        )
        self.mock_responses.start()
        self.addCleanup(self.mock_responses.stop)
        self.addCleanup(self.mock_responses.reset)
        clock_patcher = mock.patch("recidiviz.eomis.client.time")
        clock_patcher.start().time.return_value = 1893456000.0
        self.addCleanup(clock_patcher.stop)
        self.client = UsCoEomisContactClient(
            base_url=BASE_URL, credentials=fake_credentials()
        )

    def _serve(
        self,
        *,
        pages_by_option: dict[str, _Pages],
        timed_out_options: frozenset[str] = frozenset(),
        selected_offender_id: str = OFFENDER_ID,
        refuses_login: bool = False,
    ) -> _FakeContactScreens:
        return _FakeContactScreens(
            self.mock_responses,
            pages_by_option=pages_by_option,
            timed_out_options=timed_out_options,
            selected_offender_id=selected_offender_id,
            refuses_login=refuses_login,
        )

    def _assert_logged_out_last(self, screens: _FakeContactScreens) -> None:
        self.assertEqual(
            (
                "POST",
                LOGOUT_URL,
                [
                    ("processLogoff", "Y"),
                    ("option", "logoffSystem"),
                    ("uuid", FAKE_CONTACT_UUID),
                ],
            ),
            screens.requests[-1],
        )


class TestUsCoEomisContactClient(_ContactClientTestCase):
    """Tests for UsCoEomisContactClient against synthetic PPSS034 pages."""

    def test_add_contact_full_sequence(self) -> None:
        screens = self._serve(pages_by_option=PAGES_BY_OPTION)

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(FORM)

        self.assertTrue(is_contact_added)
        self.assertEqual(
            [
                ("GET", LOGIN_DISPATCH_URL, []),
                (
                    "POST",
                    LOGIN_HANDLER_URL,
                    [
                        ("task", "LoginHandler"),
                        ("option", "fromLogon"),
                        ("fromLogon", "fromLogon"),
                        (
                            "PCSETTINGS",
                            "<PCSETTINGS><RESOLUTION><WIDTH>1920</WIDTH>"
                            "<HEIGHT>1080</HEIGHT></RESOLUTION></PCSETTINGS>",
                        ),
                        ("securityMsgAccept", "N"),
                        ("userId", "not-a-real-user"),
                        ("passwd", "not-a-real-secret"),
                    ],
                ),
                (
                    "GET",
                    CONTROLLER_URL + "?task=InmateSynopsisServlet"
                    "&option=detailFromInmateByProf&OffenderId=99999999"
                    "&uuid=11111111-2222-4333-8444-555555555555",
                    [],
                ),
                (
                    "GET",
                    CONTROLLER_URL + "?task=HeaderServlet&option=nonMedicalHeader"
                    "&uuid=11111111-2222-4333-8444-555555555555",
                    [],
                ),
                ("GET", BROWSE_URL, []),
                (
                    "POST",
                    POST_URL,
                    [
                        ("IO_NAME", "PPSS034A"),
                        ("task", "ClientSupervisionContactServlet"),
                        ("option", "prepareToAdd"),
                        ("newListStart", ""),
                        ("_forwardToServlet", ""),
                        ("_forwardToMethod", ""),
                        ("uuid", "11111111-2222-4333-8444-555555555555"),
                    ],
                ),
                (
                    "POST",
                    POST_URL,
                    [
                        ("IO_NAME", "PPSS034B"),
                        ("task", "ClientSupervisionContactServlet"),
                        ("option", "contactTypeChosen"),
                        ("dateLastUpdate", ""),
                        ("timeLastUpdate", ""),
                        ("staffLastUpdate", ""),
                        ("alreadyWarned", ""),
                        ("mode", "add"),
                        ("scheduleNextOfficeVisit", "N"),
                        ("fromJSP", "PPSS034A"),
                        ("OffenderAppointmentDt", ""),
                        ("OffenderApptBeginTime", ""),
                        ("OffenderApptStaff", ""),
                        ("fromApptSchedDetail", ""),
                        ("_forwardToServlet", ""),
                        ("_forwardToMethod", ""),
                        ("origContactDate", ""),
                        ("origContactTime", ""),
                        ("stdFormType", ""),
                        ("stdFormDatePrepared", ""),
                        ("stdFormTimePrepared", ""),
                        ("stdFormFramework", ""),
                        ("stdFormVersion", ""),
                        ("ScannedDocSeq", ""),
                        ("noParticipants", ""),
                        ("contactDate", "03/15/2030"),
                        ("contactDateDATE", "03/15/2030"),
                        ("contactTimeDisplay", "02:05:09 PM"),
                        ("contactTimePREV", "02:05:09 PM"),
                        ("contactTime", "14:05:09"),
                        ("contactOffice", "900000102"),
                        ("contactStaff", "900000301"),
                        ("contactType", "OV2"),
                        (
                            "codeValueOnhelpFlag",
                            '{"id":"contactType", "codeTable":"CDCNTTYP"}',
                        ),
                        ("contactMethod", "2"),
                        ("numCollateral", "0"),
                        ("contactDuration", "30"),
                        ("employmentStatus", "A"),
                        ("secondStaff", ""),
                        ("thirdStaff", ""),
                        ("relative", ""),
                        ("employer", ""),
                        ("agencyType", ""),
                        (
                            "codeValueOnhelpFlag",
                            '{"id":"agencyType", "codeTable":"ORGTYPE"}',
                        ),
                        (
                            "contactComments",
                            "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
                            "<p>Cafe - next visit in two weeks.</p><p><br></p>"
                            "<p>Entered via Recidiviz by A. Officer</p>",
                        ),
                        ("apptDate", ""),
                        ("apptDateDATE", "N"),
                        ("apptTimeDisplay", ""),
                        ("apptTimePREV", ""),
                        ("apptTime", ""),
                        ("uuid", "11111111-2222-4333-8444-555555555555"),
                    ],
                ),
                (
                    "POST",
                    POST_URL,
                    [
                        ("IO_NAME", "PPSS034B"),
                        ("task", "ClientSupervisionContactServlet"),
                        ("option", "addAndPrepareToUpdate"),
                        ("dateLastUpdate", ""),
                        ("timeLastUpdate", ""),
                        ("staffLastUpdate", ""),
                        ("alreadyWarned", ""),
                        ("mode", "add"),
                        ("scheduleNextOfficeVisit", "N"),
                        ("fromJSP", "PPSS034A"),
                        ("OffenderAppointmentDt", ""),
                        ("OffenderApptBeginTime", ""),
                        ("OffenderApptStaff", ""),
                        ("fromApptSchedDetail", ""),
                        ("_forwardToServlet", ""),
                        ("_forwardToMethod", ""),
                        ("origContactDate", ""),
                        ("origContactTime", ""),
                        ("stdFormType", ""),
                        ("stdFormDatePrepared", ""),
                        ("stdFormTimePrepared", ""),
                        ("stdFormFramework", ""),
                        ("stdFormVersion", ""),
                        ("ScannedDocSeq", ""),
                        ("noParticipants", ""),
                        ("contactDate", "03/15/2030"),
                        ("contactDateDATE", "03/15/2030"),
                        ("contactTimeDisplay", "02:05:09 PM"),
                        ("contactTimePREV", "02:05:09 PM"),
                        ("contactTime", "14:05:09"),
                        ("contactOffice", "900000102"),
                        ("contactStaff", "900000301"),
                        ("contactType", "OV2"),
                        (
                            "codeValueOnhelpFlag",
                            '{"id":"contactType", "codeTable":"CDCNTTYP"}',
                        ),
                        ("contactMethod", "2"),
                        ("numCollateral", "0"),
                        ("contactDuration", "30"),
                        ("employmentStatus", "A"),
                        ("secondStaff", ""),
                        ("thirdStaff", ""),
                        ("relative", ""),
                        ("employer", ""),
                        ("agencyType", ""),
                        (
                            "codeValueOnhelpFlag",
                            '{"id":"agencyType", "codeTable":"ORGTYPE"}',
                        ),
                        ("SCRNEXTN_revisionNumber", "2499"),
                        ("SCRNEXTN_SUBPARENT_000_contactCodes", ""),
                        (
                            "contactComments",
                            "<p>Paid 50% + fees &amp; fines &lt;on time&gt;.</p><p><br></p>"
                            "<p>Cafe - next visit in two weeks.</p><p><br></p>"
                            "<p>Entered via Recidiviz by A. Officer</p>",
                        ),
                        ("apptDate", ""),
                        ("apptDateDATE", "N"),
                        ("apptTimeDisplay", ""),
                        ("apptTimePREV", ""),
                        ("apptTime", ""),
                        ("uuid", "11111111-2222-4333-8444-555555555555"),
                    ],
                ),
                ("GET", BROWSE_URL, []),
                (
                    "GET",
                    CONTROLLER_URL + "?task=ClientSupervisionContactServlet"
                    "&option=detail&contactDate=03%2F15%2F2030"
                    "&contactTime=14%3A05%3A09&scrollTop=0"
                    "&uuid=11111111-2222-4333-8444-555555555555",
                    [],
                ),
                (
                    "POST",
                    LOGOUT_URL,
                    [
                        ("processLogoff", "Y"),
                        ("option", "logoffSystem"),
                        ("uuid", "11111111-2222-4333-8444-555555555555"),
                    ],
                ),
            ],
            screens.requests,
        )

    def test_save_body_encodes_each_value_once(self) -> None:
        """The browser sends the comment's %, +, & and paragraph tags encoded
        once; the escaped &amp;, &lt; and &gt; are encoded like any other text."""
        self._serve(pages_by_option=PAGES_BY_OPTION)

        with self.client.offender_session(offender_id=OFFENDER_ID):
            self.client.add_contact(FORM)

        save_request = self.mock_responses.calls[7].request
        self.assertEqual(
            "IO_NAME=PPSS034B&task=ClientSupervisionContactServlet"
            "&option=addAndPrepareToUpdate&dateLastUpdate=&timeLastUpdate="
            "&staffLastUpdate=&alreadyWarned=&mode=add&scheduleNextOfficeVisit=N"
            "&fromJSP=PPSS034A&OffenderAppointmentDt=&OffenderApptBeginTime="
            "&OffenderApptStaff=&fromApptSchedDetail=&_forwardToServlet="
            "&_forwardToMethod=&origContactDate=&origContactTime=&stdFormType="
            "&stdFormDatePrepared=&stdFormTimePrepared=&stdFormFramework="
            "&stdFormVersion=&ScannedDocSeq=&noParticipants="
            "&contactDate=03%2F15%2F2030&contactDateDATE=03%2F15%2F2030"
            "&contactTimeDisplay=02%3A05%3A09+PM&contactTimePREV=02%3A05%3A09+PM"
            "&contactTime=14%3A05%3A09&contactOffice=900000102"
            "&contactStaff=900000301&contactType=OV2"
            "&codeValueOnhelpFlag=%7B%22id%22%3A%22contactType%22%2C"
            "+%22codeTable%22%3A%22CDCNTTYP%22%7D"
            "&contactMethod=2&numCollateral=0&contactDuration=30"
            "&employmentStatus=A&secondStaff=&thirdStaff=&relative=&employer="
            "&agencyType="
            "&codeValueOnhelpFlag=%7B%22id%22%3A%22agencyType%22%2C"
            "+%22codeTable%22%3A%22ORGTYPE%22%7D"
            "&SCRNEXTN_revisionNumber=2499&SCRNEXTN_SUBPARENT_000_contactCodes="
            "&contactComments=%3Cp%3EPaid+50%25+%2B+fees+%26amp%3B+fines+"
            "%26lt%3Bon+time%26gt%3B.%3C%2Fp%3E%3Cp%3E%3Cbr%3E%3C%2Fp%3E"
            "%3Cp%3ECafe+-+next+visit+in+two+weeks.%3C%2Fp%3E%3Cp%3E%3Cbr%3E%3C%2Fp%3E"
            "%3Cp%3EEntered+via+Recidiviz+by+A.+Officer%3C%2Fp%3E"
            "&apptDate=&apptDateDATE=N&apptTimeDisplay=&apptTimePREV=&apptTime="
            "&uuid=11111111-2222-4333-8444-555555555555",
            save_request.body,
        )

    def test_add_contact_with_a_fraction_of_a_second_reads_its_save_back(
        self,
    ) -> None:
        """eOMIS saves the contact at 14:05:09, the whole second posted, so the
        read-back must look there rather than at 14:05:09.250."""
        screens = self._serve(pages_by_option=PAGES_BY_OPTION)
        form = attr.evolve(
            FORM, contact_date_time=datetime(2030, 3, 15, 14, 5, 9, 250000)
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            self.client.add_contact(form)

        self.assertEqual(
            (
                "GET",
                CONTROLLER_URL + "?task=ClientSupervisionContactServlet"
                "&option=detail&contactDate=03%2F15%2F2030"
                "&contactTime=14%3A05%3A09&scrollTop=0"
                "&uuid=11111111-2222-4333-8444-555555555555",
                [],
            ),
            screens.requests[-2],
        )

    def test_maintenance_page_raises_eomis_unavailable(self) -> None:
        screens = self._serve(
            pages_by_option={**PAGES_BY_OPTION, "browse": MAINTENANCE_PAGE}
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[OPEN_CONTACT_LISTING\] "
            r"with category \[EOMIS_UNAVAILABLE\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_session_lost_before_save_raises_eomis_unavailable(self) -> None:
        screens = self._serve(
            pages_by_option={**PAGES_BY_OPTION, "prepareToAdd": SESSION_LOST_PAGE}
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[PREPARE_TO_ADD\] "
            r"with category \[EOMIS_UNAVAILABLE\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_session_lost_on_save_raises_unknown_outcome(self) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "addAndPrepareToUpdate": SESSION_LOST_PAGE,
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[SAVE_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_refused_save_of_a_contact_eomis_already_holds_returns_false(
        self,
    ) -> None:
        """eOMIS holds one contact per person, date and time. A retry of a save
        that succeeded is refused without the success message, and the contact
        already there holds the posted values and note."""
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "addAndPrepareToUpdate": contact_save_response_html(
                    [SAVED_ROW, *LISTING_PAGE_ONE_ROWS],
                    total_rows=7,
                    missing_contact_date="03/15/2030",
                    missing_contact_time="14:05:19",
                    shows_success_message=False,
                ),
            }
        )

        with self.assertLogs(level="INFO") as logs:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                is_contact_added = self.client.add_contact(FORM)

        self.assertFalse(is_contact_added)
        self.assertIn(
            "INFO:root:US_CO contact note: eOMIS already held this contact; nothing "
            "new was saved",
            logs.output,
        )

    def test_refused_save_with_another_contact_at_that_time_raises_unknown_outcome(
        self,
    ) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "addAndPrepareToUpdate": contact_save_response_html(
                    [SAVED_ROW, *LISTING_PAGE_ONE_ROWS],
                    total_rows=7,
                    missing_contact_date="03/15/2030",
                    missing_contact_time="14:05:19",
                    shows_success_message=False,
                ),
                # An officer's own contact at the posted date and time.
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="30",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments="<p>Met at the office.</p>",
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_detail_answered_with_the_add_form_raises_unknown_outcome(
        self,
    ) -> None:
        """After a refused save, eOMIS answered a detail request with the failed
        add form, which echoes the posted values, so it must never count as the
        stored contact."""
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "addAndPrepareToUpdate": contact_save_response_html(
                    [SAVED_ROW, *LISTING_PAGE_ONE_ROWS],
                    total_rows=7,
                    missing_contact_date="03/15/2030",
                    missing_contact_time="14:05:19",
                    shows_success_message=False,
                ),
                "detail": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self.assertEqual(
            "Detail page is in mode [add], not [view]", str(raised.exception.__cause__)
        )
        self._assert_logged_out_last(screens)

    def test_saved_contact_staff_mismatch_raises_unknown_outcome(self) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                # eOMIS kept the service account as Contact Staff.
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000999",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="30",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments=EXPECTED_CONTACT_COMMENTS,
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_saved_comment_mismatch_raises_unknown_outcome(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                # eOMIS dropped the escaping on the ampersand.
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="30",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments=(
                        "<p>Paid 50% + fees & fines &lt;on time&gt;.</p><p><br></p>"
                        "<p>Cafe - next visit in two weeks.</p><p><br></p>"
                        "<p>Entered via Recidiviz by A. Officer</p>"
                    ),
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_saved_office_mismatch_raises_unknown_outcome(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                # eOMIS kept the form's default office.
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000101",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="30",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments=EXPECTED_CONTACT_COMMENTS,
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_saved_duration_mismatch_raises_unknown_outcome(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="45",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments=EXPECTED_CONTACT_COMMENTS,
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_saved_employment_status_mismatch_raises_unknown_outcome(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="30",
                    employment_status="",
                    contact_codes=[],
                    contact_comments=EXPECTED_CONTACT_COMMENTS,
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_refused_save_of_a_contact_with_another_duration_raises_unknown_outcome(
        self,
    ) -> None:
        """A save at a taken date and time is refused, so a resubmit that changes
        only the duration must not count as already written."""
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "addAndPrepareToUpdate": contact_save_response_html(
                    [SAVED_ROW, *LISTING_PAGE_ONE_ROWS],
                    total_rows=7,
                    missing_contact_date="03/15/2030",
                    missing_contact_time="14:05:19",
                    shows_success_message=False,
                ),
                "detail": contact_detail_html(
                    contact_date="03/15/2030",
                    contact_time="14:05:09",
                    contact_time_display="02:05:09 PM",
                    contact_office="900000102",
                    contact_staff="900000301",
                    contact_type="OV2",
                    contact_method="2",
                    contact_duration="45",
                    employment_status="A",
                    contact_codes=[],
                    contact_comments=EXPECTED_CONTACT_COMMENTS,
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_method_the_form_does_not_offer_raises_before_saving(self) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                # The location's form leaves out Offender FTF, the method FORM posts.
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace("<option value='2'>Offender FTF</option>", ""),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[CHOOSE_CONTACT_LOCATION\] with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

        self.assertEqual(
            "Form's dropdowns don't offer the posted value for fields "
            "['contactMethod']",
            str(raised.exception.__cause__),
        )
        self.assertNotIn(
            "addAndPrepareToUpdate",
            [dict(body).get("option") for _, _, body in screens.requests],
        )

    def test_office_the_form_does_not_offer_raises_before_saving(self) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                # The location's form leaves out the office FORM posts.
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace(
                    "<option value='900000102'>Test Parole Office South</option>", ""
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[CHOOSE_CONTACT_LOCATION\] with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

        self.assertEqual(
            "Form's dropdowns don't offer the posted value for fields "
            "['contactOffice']",
            str(raised.exception.__cause__),
        )
        self.assertNotIn(
            "addAndPrepareToUpdate",
            [dict(body).get("option") for _, _, body in screens.requests],
        )

    def test_location_form_for_another_location_raises_unexpected_page(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "contactTypeChosen": contact_form_html(
                    contact_type="FC2", revision_number="2489", contact_codes=[]
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[CHOOSE_CONTACT_LOCATION\] with category \[UNEXPECTED_PAGE\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

    def test_location_form_repeating_a_posted_field_raises_before_saving(
        self,
    ) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace(
                    "</form>",
                    "<input type='hidden' name='contactMethod' value='1'></form>",
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[SAVE_CONTACT\] with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

        self.assertEqual(
            "Form repeats fields ['contactMethod']",
            str(raised.exception.__cause__),
        )
        self.assertNotIn(
            "addAndPrepareToUpdate",
            [dict(body).get("option") for _, _, body in screens.requests],
        )

    def test_location_form_repeating_a_participant_field_raises_before_saving(
        self,
    ) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace(
                    "</form>",
                    "<input type='hidden' name='secondStaff' value='900000302'></form>",
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[SAVE_CONTACT\] with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

        self.assertEqual(
            "Form repeats fields ['secondStaff']",
            str(raised.exception.__cause__),
        )
        self.assertNotIn(
            "addAndPrepareToUpdate",
            [dict(body).get("option") for _, _, body in screens.requests],
        )

    def test_location_form_with_a_uuid_field_raises_before_saving(self) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace(
                    "</form>",
                    "<input type='hidden' name='uuid' "
                    "value='99999999-8888-4777-8666-555555555555'></form>",
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step "
            r"\[SAVE_CONTACT\] with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)

        self.assertEqual(
            "Form has a [uuid] field, which add_contact appends itself",
            str(raised.exception.__cause__),
        )
        self.assertNotIn(
            "addAndPrepareToUpdate",
            [dict(body).get("option") for _, _, body in screens.requests],
        )

    def test_listing_timeout_raises_eomis_unavailable(self) -> None:
        screens = self._serve(
            pages_by_option=PAGES_BY_OPTION, timed_out_options=frozenset({"browse"})
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[OPEN_CONTACT_LISTING\] "
            r"with category \[EOMIS_UNAVAILABLE\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_save_timeout_raises_unknown_outcome(self) -> None:
        screens = self._serve(
            pages_by_option=PAGES_BY_OPTION,
            timed_out_options=frozenset({"addAndPrepareToUpdate"}),
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[SAVE_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(FORM)
        self._assert_logged_out_last(screens)

    def test_refused_login_raises_login_refused(self) -> None:
        self._serve(pages_by_option=PAGES_BY_OPTION, refuses_login=True)

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[LOGIN\] "
            r"with category \[EOMIS_LOGIN_REFUSED\]$",
        ):
            with self.client.offender_session(offender_id=OFFENDER_ID):
                pass

    def test_wrong_offender_selected_raises_without_chaining_the_ids(self) -> None:
        screens = self._serve(
            pages_by_option=PAGES_BY_OPTION, selected_offender_id="88888888"
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[SELECT_OFFENDER\] "
            r"with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                pass
        self.assertIsNone(raised.exception.__cause__)
        self.assertIsNone(raised.exception.__context__)
        self._assert_logged_out_last(screens)


EMPLOYMENT_VERIFICATION = UsCoContactCodeSubextension.employment_verification(
    verification_type=UsCoEmploymentVerificationType.OTHER,
    employer_name="Acme Diner",
)
MOTIVATIONAL_INTERVIEW = UsCoContactCodeSubextension.motivational_interview(
    interview_notes="Discussed goals for the next month."
)
VERBAL_REVIEW_OF_RULES = UsCoContactCodeSubextension.verbal_review_of_rules(
    brief_summary="Reviewed curfew & travel rules."
)
DIRECTIVE_LAWFUL_ORDER = UsCoContactCodeSubextension.directive_lawful_order(
    date_served=date(2030, 3, 15), reason="Report to the office weekly."
)
EQUIPMENT = UsCoContactCodeSubextension.equipment(
    status=UsCoEquipmentStatus.EQUIPMENT_CHECK_ALL_GOOD, location="Office"
)

# The fields FORM's add form posts ahead of option, for every option.
FORM_FIELDS_BEFORE_OPTION = [
    ("IO_NAME", "PPSS034B"),
    ("task", "ClientSupervisionContactServlet"),
]
# The fields FORM's add form posts between option and its first contact code
# select, once its contact location is chosen.
FORM_FIELDS_BEFORE_CODES = [
    ("dateLastUpdate", ""),
    ("timeLastUpdate", ""),
    ("staffLastUpdate", ""),
    ("alreadyWarned", ""),
    ("mode", "add"),
    ("scheduleNextOfficeVisit", "N"),
    ("fromJSP", "PPSS034A"),
    ("OffenderAppointmentDt", ""),
    ("OffenderApptBeginTime", ""),
    ("OffenderApptStaff", ""),
    ("fromApptSchedDetail", ""),
    ("_forwardToServlet", ""),
    ("_forwardToMethod", ""),
    ("origContactDate", ""),
    ("origContactTime", ""),
    ("stdFormType", ""),
    ("stdFormDatePrepared", ""),
    ("stdFormTimePrepared", ""),
    ("stdFormFramework", ""),
    ("stdFormVersion", ""),
    ("ScannedDocSeq", ""),
    ("noParticipants", ""),
    ("contactDate", "03/15/2030"),
    ("contactDateDATE", "03/15/2030"),
    ("contactTimeDisplay", "02:05:09 PM"),
    ("contactTimePREV", "02:05:09 PM"),
    ("contactTime", "14:05:09"),
    ("contactOffice", "900000102"),
    ("contactStaff", "900000301"),
    ("contactType", "OV2"),
    ("codeValueOnhelpFlag", '{"id":"contactType", "codeTable":"CDCNTTYP"}'),
    ("contactMethod", "2"),
    ("numCollateral", "0"),
    ("contactDuration", "30"),
    ("employmentStatus", "A"),
    ("secondStaff", ""),
    ("thirdStaff", ""),
    ("relative", ""),
    ("employer", ""),
    ("agencyType", ""),
    ("codeValueOnhelpFlag", '{"id":"agencyType", "codeTable":"ORGTYPE"}'),
    ("SCRNEXTN_revisionNumber", "2499"),
]
# The fields FORM's add form posts after its contact codes, ahead of the uuid.
FORM_FIELDS_AFTER_CODES = [
    ("contactComments", EXPECTED_CONTACT_COMMENTS),
    ("apptDate", ""),
    ("apptDateDATE", "N"),
    ("apptTimeDisplay", ""),
    ("apptTimePREV", ""),
    ("apptTime", ""),
]

# FORM with all five contact codes, as the detail page shows it once saved.
DETAIL_PAGE_WITH_EVERY_CODE = contact_detail_html(
    contact_date="03/15/2030",
    contact_time="14:05:09",
    contact_time_display="02:05:09 PM",
    contact_office="900000102",
    contact_staff="900000301",
    contact_type="OV2",
    contact_method="2",
    contact_duration="30",
    employment_status="A",
    contact_comments=EXPECTED_CONTACT_COMMENTS,
    contact_codes=[
        FakeContactCode(
            code="043",
            revision_number="7100",
            field_values={"verificationType": "6", "employerName": "Acme Diner"},
        ),
        FakeContactCode(
            code="301",
            revision_number="7101",
            field_values={
                "interviewNotes_301": "<p>Discussed goals for the next month.</p>"
            },
        ),
        FakeContactCode(
            code="101",
            revision_number="7102",
            field_values={
                "briefSummary_101": "<p>Reviewed curfew &amp; travel rules.</p>"
            },
        ),
        FakeContactCode(
            code="035",
            revision_number="7103",
            field_values={
                "dateServed_035": "03/15/2030",
                "reason_035": "<p>Report to the office weekly.</p>",
            },
        ),
        FakeContactCode(
            code="008",
            revision_number="7104",
            field_values={"status_008": "002", "location_008": "Office"},
        ),
    ],
)


def _equipment_detail_page(*, contact_codes: list[FakeContactCode]) -> str:
    """Returns FORM's detail page holding contact_codes."""
    return contact_detail_html(
        contact_date="03/15/2030",
        contact_time="14:05:09",
        contact_time_display="02:05:09 PM",
        contact_office="900000102",
        contact_staff="900000301",
        contact_type="OV2",
        contact_method="2",
        contact_duration="30",
        employment_status="A",
        contact_comments=EXPECTED_CONTACT_COMMENTS,
        contact_codes=contact_codes,
    )


def _posted_options(screens: _FakeContactScreens) -> list[str]:
    """Returns the option of each POST screens received, in order."""
    return [
        dict(body)["option"] for method, _, body in screens.requests if method == "POST"
    ]


def _refresh_bodies(screens: _FakeContactScreens) -> list[list[tuple[str, str]]]:
    """Returns the form body of each refreshSubextensions POST, in order."""
    return [
        body
        for _, _, body in screens.requests
        if ("option", "refreshSubextensions") in body
    ]


def _save_body(screens: _FakeContactScreens) -> list[tuple[str, str]]:
    """Returns the form body of the one addAndPrepareToUpdate POST."""
    (save_body,) = [
        body
        for _, _, body in screens.requests
        if ("option", "addAndPrepareToUpdate") in body
    ]
    return save_body


class TestUsCoSupervisionContactFormContactCodes(TestCase):
    """Tests for the contact codes of UsCoSupervisionContactForm."""

    def test_contact_code_form_values_put_each_code_in_its_slot(self) -> None:
        form = attr.evolve(FORM, contact_codes=[EQUIPMENT, EMPLOYMENT_VERIFICATION])

        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008": "002",
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008": "Office",
                "SCRNEXTN_SUBEXTN_001_contactCodes_043_verificationType": "6",
                "SCRNEXTN_SUBEXTN_001_contactCodes_043_employerName": "Acme Diner",
            },
            form.contact_code_form_values(slot_count=2),
        )

    def test_contact_code_form_values_leave_out_later_slots(self) -> None:
        form = attr.evolve(FORM, contact_codes=[EQUIPMENT, EMPLOYMENT_VERIFICATION])

        self.assertEqual(
            {
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008": "002",
                "SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008": "Office",
            },
            form.contact_code_form_values(slot_count=1),
        )

    def test_repeated_contact_code_raises(self) -> None:
        with self.assertRaisesRegex(
            ValueError, r"^Contact codes \['008'\] appear more than once$"
        ):
            attr.evolve(
                FORM,
                contact_codes=[
                    EQUIPMENT,
                    UsCoContactCodeSubextension.equipment(
                        status=UsCoEquipmentStatus.STRAP_BAD, location=None
                    ),
                ],
            )


class TestIsSaveFieldSafeToPrint(TestCase):
    """Tests for is_save_field_safe_to_print."""

    def test_codes_counts_and_revision_numbers_are_safe(self) -> None:
        self.assertTrue(is_save_field_safe_to_print("contactType"))
        self.assertTrue(is_save_field_safe_to_print("contactMethod"))
        self.assertTrue(is_save_field_safe_to_print("contactDuration"))
        self.assertTrue(is_save_field_safe_to_print("numCollateral"))
        self.assertTrue(
            is_save_field_safe_to_print("SCRNEXTN_SUBPARENT_000_contactCodes_043")
        )
        self.assertTrue(
            is_save_field_safe_to_print("SCRNEXTN_SUBPARENT_001_contactCodes")
        )
        self.assertTrue(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_000_contactCodes_043_revisionNumber"
            )
        )
        self.assertTrue(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType"
            )
        )
        self.assertTrue(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_004_contactCodes_008_status_008"
            )
        )

    def test_fields_that_can_hold_officer_text_or_ids_are_not_safe(self) -> None:
        self.assertFalse(is_save_field_safe_to_print("contactComments"))
        self.assertFalse(is_save_field_safe_to_print("contactStaff"))
        self.assertFalse(is_save_field_safe_to_print("contactOffice"))
        self.assertFalse(is_save_field_safe_to_print("uuid"))
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName"
            )
        )
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_001_contactCodes_301_interviewNotes_301"
            )
        )
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101"
            )
        )
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035"
            )
        )
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_003_contactCodes_035_reason_035"
            )
        )
        self.assertFalse(
            is_save_field_safe_to_print(
                "SCRNEXTN_SUBEXTN_004_contactCodes_008_location_008"
            )
        )


class TestUsCoEomisContactClientContactCodes(_ContactClientTestCase):
    """Tests for how UsCoEomisContactClient adds, saves and checks contact codes
    against synthetic PPSS034 pages."""

    def _prepare_save(
        self, contact_codes: list[UsCoContactCodeSubextension]
    ) -> tuple[_FakeContactScreens, UsCoContactSavePayload]:
        """Returns the screens and the save prepare_contact_save builds for FORM
        with contact_codes."""
        screens = self._serve(pages_by_option=PAGES_BY_OPTION)
        with self.client.offender_session(offender_id=OFFENDER_ID):
            save_payload = self.client.prepare_contact_save(
                attr.evolve(FORM, contact_codes=contact_codes)
            )
        return screens, save_payload

    def test_employment_verification_alone(self) -> None:
        screens, save_payload = self._prepare_save([EMPLOYMENT_VERIFICATION])

        self.assertEqual(
            [
                [
                    *FORM_FIELDS_BEFORE_OPTION,
                    ("option", "refreshSubextensions"),
                    *FORM_FIELDS_BEFORE_CODES,
                    ("SCRNEXTN_SUBPARENT_000_contactCodes", "043"),
                    *FORM_FIELDS_AFTER_CODES,
                    ("uuid", FAKE_CONTACT_UUID),
                    ("subExtnDetailBeanName", "detail"),
                    ("subExtnCodeTable", "CO_CONTACTCODE"),
                    ("subExtnCodeValue", "043"),
                    ("subExtnCalledMethod", "contactTypeChosen"),
                ]
            ],
            _refresh_bodies(screens),
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_043", "043"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_revisionNumber", "7100"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType", "6"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName", "Acme Diner"),
                ("SCRNEXTN_SUBPARENT_001_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )
        self.assertEqual(POST_URL, save_payload.referer)

    def test_motivational_interview_alone(self) -> None:
        screens, save_payload = self._prepare_save([MOTIVATIONAL_INTERVIEW])

        self.assertEqual(
            [
                [
                    *FORM_FIELDS_BEFORE_OPTION,
                    ("option", "refreshSubextensions"),
                    *FORM_FIELDS_BEFORE_CODES,
                    ("SCRNEXTN_SUBPARENT_000_contactCodes", "301"),
                    *FORM_FIELDS_AFTER_CODES,
                    ("uuid", FAKE_CONTACT_UUID),
                    ("subExtnDetailBeanName", "detail"),
                    ("subExtnCodeTable", "CO_CONTACTCODE"),
                    ("subExtnCodeValue", "301"),
                    ("subExtnCalledMethod", "contactTypeChosen"),
                ]
            ],
            _refresh_bodies(screens),
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_301", "301"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_301_revisionNumber", "7100"),
                (
                    "SCRNEXTN_SUBEXTN_000_contactCodes_301_interviewNotes_301",
                    "<p>Discussed goals for the next month.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_001_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )

    def test_verbal_review_of_rules_alone(self) -> None:
        screens, save_payload = self._prepare_save([VERBAL_REVIEW_OF_RULES])

        self.assertEqual(
            [
                [
                    *FORM_FIELDS_BEFORE_OPTION,
                    ("option", "refreshSubextensions"),
                    *FORM_FIELDS_BEFORE_CODES,
                    ("SCRNEXTN_SUBPARENT_000_contactCodes", "101"),
                    *FORM_FIELDS_AFTER_CODES,
                    ("uuid", FAKE_CONTACT_UUID),
                    ("subExtnDetailBeanName", "detail"),
                    ("subExtnCodeTable", "CO_CONTACTCODE"),
                    ("subExtnCodeValue", "101"),
                    ("subExtnCalledMethod", "contactTypeChosen"),
                ]
            ],
            _refresh_bodies(screens),
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_101", "101"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_101_revisionNumber", "7100"),
                (
                    "SCRNEXTN_SUBEXTN_000_contactCodes_101_briefSummary_101",
                    "<p>Reviewed curfew &amp; travel rules.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_001_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )

    def test_directive_lawful_order_alone(self) -> None:
        screens, save_payload = self._prepare_save([DIRECTIVE_LAWFUL_ORDER])

        self.assertEqual(
            [
                [
                    *FORM_FIELDS_BEFORE_OPTION,
                    ("option", "refreshSubextensions"),
                    *FORM_FIELDS_BEFORE_CODES,
                    ("SCRNEXTN_SUBPARENT_000_contactCodes", "035"),
                    *FORM_FIELDS_AFTER_CODES,
                    ("uuid", FAKE_CONTACT_UUID),
                    ("subExtnDetailBeanName", "detail"),
                    ("subExtnCodeTable", "CO_CONTACTCODE"),
                    ("subExtnCodeValue", "035"),
                    ("subExtnCalledMethod", "contactTypeChosen"),
                ]
            ],
            _refresh_bodies(screens),
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_035", "035"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_035_revisionNumber", "7100"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_035_dateServed_035", "03/15/2030"),
                (
                    "SCRNEXTN_SUBEXTN_000_contactCodes_035_dateServed_035DATE",
                    "03/15/2030",
                ),
                (
                    "SCRNEXTN_SUBEXTN_000_contactCodes_035_reason_035",
                    "<p>Report to the office weekly.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_001_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )

    def test_equipment_alone(self) -> None:
        screens, save_payload = self._prepare_save([EQUIPMENT])

        self.assertEqual(
            [
                [
                    *FORM_FIELDS_BEFORE_OPTION,
                    ("option", "refreshSubextensions"),
                    *FORM_FIELDS_BEFORE_CODES,
                    ("SCRNEXTN_SUBPARENT_000_contactCodes", "008"),
                    *FORM_FIELDS_AFTER_CODES,
                    ("uuid", FAKE_CONTACT_UUID),
                    ("subExtnDetailBeanName", "detail"),
                    ("subExtnCodeTable", "CO_CONTACTCODE"),
                    ("subExtnCodeValue", "008"),
                    ("subExtnCalledMethod", "contactTypeChosen"),
                ]
            ],
            _refresh_bodies(screens),
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_008", "008"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_008_revisionNumber", "7100"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008", "002"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008", "Office"),
                ("SCRNEXTN_SUBPARENT_001_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )

    def test_every_code_takes_one_refresh_each_carrying_earlier_codes(
        self,
    ) -> None:
        screens, save_payload = self._prepare_save(
            [
                EMPLOYMENT_VERIFICATION,
                MOTIVATIONAL_INTERVIEW,
                VERBAL_REVIEW_OF_RULES,
                DIRECTIVE_LAWFUL_ORDER,
                EQUIPMENT,
            ]
        )

        refresh_bodies = _refresh_bodies(screens)
        self.assertEqual(
            ["043", "301", "101", "035", "008"],
            [dict(body)["subExtnCodeValue"] for body in refresh_bodies],
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "refreshSubextensions"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_043", "043"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_revisionNumber", "7100"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType", "6"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName", "Acme Diner"),
                ("SCRNEXTN_SUBPARENT_001_contactCodes_301", "301"),
                ("SCRNEXTN_SUBEXTN_001_contactCodes_301_revisionNumber", "7101"),
                (
                    "SCRNEXTN_SUBEXTN_001_contactCodes_301_interviewNotes_301",
                    "<p>Discussed goals for the next month.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_002_contactCodes_101", "101"),
                ("SCRNEXTN_SUBEXTN_002_contactCodes_101_revisionNumber", "7102"),
                (
                    "SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101",
                    "<p>Reviewed curfew &amp; travel rules.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_003_contactCodes_035", "035"),
                ("SCRNEXTN_SUBEXTN_003_contactCodes_035_revisionNumber", "7103"),
                ("SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035", "03/15/2030"),
                (
                    "SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035DATE",
                    "03/15/2030",
                ),
                (
                    "SCRNEXTN_SUBEXTN_003_contactCodes_035_reason_035",
                    "<p>Report to the office weekly.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_004_contactCodes", "008"),
                *FORM_FIELDS_AFTER_CODES,
                ("uuid", FAKE_CONTACT_UUID),
                ("subExtnDetailBeanName", "detail"),
                ("subExtnCodeTable", "CO_CONTACTCODE"),
                ("subExtnCodeValue", "008"),
                ("subExtnCalledMethod", "contactTypeChosen"),
            ],
            refresh_bodies[-1],
        )
        self.assertEqual(
            [
                *FORM_FIELDS_BEFORE_OPTION,
                ("option", "addAndPrepareToUpdate"),
                *FORM_FIELDS_BEFORE_CODES,
                ("SCRNEXTN_SUBPARENT_000_contactCodes_043", "043"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_revisionNumber", "7100"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType", "6"),
                ("SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName", "Acme Diner"),
                ("SCRNEXTN_SUBPARENT_001_contactCodes_301", "301"),
                ("SCRNEXTN_SUBEXTN_001_contactCodes_301_revisionNumber", "7101"),
                (
                    "SCRNEXTN_SUBEXTN_001_contactCodes_301_interviewNotes_301",
                    "<p>Discussed goals for the next month.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_002_contactCodes_101", "101"),
                ("SCRNEXTN_SUBEXTN_002_contactCodes_101_revisionNumber", "7102"),
                (
                    "SCRNEXTN_SUBEXTN_002_contactCodes_101_briefSummary_101",
                    "<p>Reviewed curfew &amp; travel rules.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_003_contactCodes_035", "035"),
                ("SCRNEXTN_SUBEXTN_003_contactCodes_035_revisionNumber", "7103"),
                ("SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035", "03/15/2030"),
                (
                    "SCRNEXTN_SUBEXTN_003_contactCodes_035_dateServed_035DATE",
                    "03/15/2030",
                ),
                (
                    "SCRNEXTN_SUBEXTN_003_contactCodes_035_reason_035",
                    "<p>Report to the office weekly.</p>",
                ),
                ("SCRNEXTN_SUBPARENT_004_contactCodes_008", "008"),
                ("SCRNEXTN_SUBEXTN_004_contactCodes_008_revisionNumber", "7104"),
                ("SCRNEXTN_SUBEXTN_004_contactCodes_008_status_008", "002"),
                ("SCRNEXTN_SUBEXTN_004_contactCodes_008_location_008", "Office"),
                ("SCRNEXTN_SUBPARENT_005_contactCodes", ""),
                *FORM_FIELDS_AFTER_CODES,
            ],
            save_payload.fields,
        )

    def test_add_contact_with_every_code_checks_them_on_the_detail_page(
        self,
    ) -> None:
        screens = self._serve(
            pages_by_option={**PAGES_BY_OPTION, "detail": DETAIL_PAGE_WITH_EVERY_CODE}
        )
        form = attr.evolve(
            FORM,
            contact_codes=[
                EMPLOYMENT_VERIFICATION,
                MOTIVATIONAL_INTERVIEW,
                VERBAL_REVIEW_OF_RULES,
                DIRECTIVE_LAWFUL_ORDER,
                EQUIPMENT,
            ],
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(form)

        self.assertTrue(is_contact_added)
        self.assertEqual(
            [
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "refreshSubextensions",
                "refreshSubextensions",
                "refreshSubextensions",
                "refreshSubextensions",
                "addAndPrepareToUpdate",
                "logoffSystem",
            ],
            _posted_options(screens),
        )

    def test_add_contact_with_blank_rich_text_reads_back_none(self) -> None:
        """eOMIS shows a rich-text field saved blank as a textarea holding None."""
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": _equipment_detail_page(
                    contact_codes=[
                        FakeContactCode(
                            code="101",
                            revision_number="7100",
                            field_values={"briefSummary_101": ""},
                        ),
                    ]
                ),
            }
        )
        form = attr.evolve(
            FORM,
            contact_codes=[
                UsCoContactCodeSubextension.verbal_review_of_rules(brief_summary=None)
            ],
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(form)

        self.assertTrue(is_contact_added)

    def test_add_contact_with_punctuated_text_reads_back_what_was_posted(
        self,
    ) -> None:
        """eOMIS removes text that looks like an HTML tag from a text input, so
        the client posts the employer name without angle brackets and reads it
        back with its quotes and ampersand."""
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": _equipment_detail_page(
                    contact_codes=[
                        FakeContactCode(
                            code="043",
                            revision_number="7100",
                            field_values={
                                "verificationType": "6",
                                "employerName": 'O\'Brien & Sons "Diner" Test',
                            },
                        ),
                    ]
                ),
            }
        )
        form = attr.evolve(
            FORM,
            contact_codes=[
                UsCoContactCodeSubextension.employment_verification(
                    verification_type=UsCoEmploymentVerificationType.OTHER,
                    employer_name='O\'Brien & Sons "Diner" <Test>',
                )
            ],
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(form)

        self.assertTrue(is_contact_added)
        self.assertEqual(
            'O\'Brien & Sons "Diner" Test',
            dict(_save_body(screens))[
                "SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName"
            ],
        )

    def _assert_add_contact_codes_fails_before_saving(
        self,
        *,
        pages_by_option: dict[str, _Pages],
        contact_codes: list[UsCoContactCodeSubextension],
        expected_cause: str,
        expected_posted_options: list[str],
    ) -> None:
        """Asserts that adding FORM with contact_codes against pages_by_option
        fails at ADD_CONTACT_CODES with UNEXPECTED_PAGE, for expected_cause,
        having posted only expected_posted_options."""
        screens = self._serve(pages_by_option=pages_by_option)

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[ADD_CONTACT_CODES\] "
            r"with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(attr.evolve(FORM, contact_codes=contact_codes))

        self.assertEqual(expected_cause, str(raised.exception.__cause__))
        self.assertEqual(expected_posted_options, _posted_options(screens))

    def test_refresh_answer_missing_a_code_field_raises_before_saving(self) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    body
                ).replace(
                    "name='SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008'",
                    "name='location_008'",
                ),
            },
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Form came back after adding code [008] without fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008']"
            ),
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
        )

    def test_refresh_answer_missing_the_revision_number_raises_before_saving(
        self,
    ) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    body
                ).replace(
                    "name='SCRNEXTN_SUBEXTN_000_contactCodes_008_revisionNumber'",
                    "name='revisionNumber'",
                ),
            },
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Form came back after adding code [008] without fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_008_revisionNumber']"
            ),
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
        )

    def test_refresh_answer_missing_the_next_slot_raises_before_saving(self) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    body
                ).replace(
                    "name='SCRNEXTN_SUBPARENT_001_contactCodes'", "name='contactCodes'"
                ),
            },
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Form came back after adding code [008] without fields "
                "['SCRNEXTN_SUBPARENT_001_contactCodes']"
            ),
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
        )

    def test_refresh_answer_with_another_code_raises_before_saving(self) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                # eOMIS answers as if 043 had been chosen instead of 008.
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    [(name, "043" if value == "008" else value) for name, value in body]
                ),
            },
            contact_codes=[EQUIPMENT],
            expected_cause="Form came back without code [008] in slot [0]",
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
        )

    def test_empty_code_select_not_offering_the_code_raises_before_refreshing(
        self,
    ) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                "contactTypeChosen": contact_form_html(
                    contact_type="OV2", revision_number="2499", contact_codes=[]
                ).replace("<option value='008'>008-EQUIPMENT</option>", ""),
            },
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Form's dropdowns don't offer the posted value for fields "
                "['SCRNEXTN_SUBPARENT_000_contactCodes']"
            ),
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "logoffSystem",
            ],
        )

    def test_code_select_not_offering_our_value_raises_before_saving(self) -> None:
        self._assert_add_contact_codes_fails_before_saving(
            pages_by_option={
                **PAGES_BY_OPTION,
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    body
                ).replace(
                    "<option value='002'>Equipment Check - All Good</option>", ""
                ),
            },
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Form's dropdowns don't offer the posted value for fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008']"
            ),
            expected_posted_options=[
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
        )

    def test_refresh_answer_repeating_a_code_field_raises_before_saving(
        self,
    ) -> None:
        screens = self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "refreshSubextensions": lambda body: contact_form_refresh_answer_html(
                    body
                ).replace(
                    "</form>",
                    "<input type='hidden' "
                    "name='SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008' "
                    "value=''></form>",
                ),
            }
        )

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[SAVE_CONTACT\] "
            r"with category \[UNEXPECTED_PAGE\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(attr.evolve(FORM, contact_codes=[EQUIPMENT]))

        self.assertEqual(
            "Form repeats fields "
            "['SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008']",
            str(raised.exception.__cause__),
        )
        self.assertEqual(
            [
                "fromLogon",
                "prepareToAdd",
                "contactTypeChosen",
                "refreshSubextensions",
                "logoffSystem",
            ],
            _posted_options(screens),
        )

    def _assert_saved_contact_check_fails(
        self,
        *,
        detail_page: str,
        contact_codes: list[UsCoContactCodeSubextension],
        expected_cause: str,
    ) -> None:
        """Asserts that adding FORM with contact_codes, whose detail page is
        detail_page, fails at CHECK_SAVED_CONTACT with UNKNOWN_OUTCOME, for
        expected_cause."""
        self._serve(pages_by_option={**PAGES_BY_OPTION, "detail": detail_page})

        with self.assertRaisesRegex(
            UsCoContactNoteWritebackError,
            r"^US_CO contact note writeback failed at step \[CHECK_SAVED_CONTACT\] "
            r"with category \[UNKNOWN_OUTCOME\]$",
        ) as raised:
            with self.client.offender_session(offender_id=OFFENDER_ID):
                self.client.add_contact(attr.evolve(FORM, contact_codes=contact_codes))

        self.assertEqual(expected_cause, str(raised.exception.__cause__))

    def test_saved_contact_without_the_code_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(contact_codes=[]),
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Saved contact's detail page differs in fields ['contactCodes', "
                "'SCRNEXTN_SUBEXTN_000_contactCodes_008_status_008', "
                "'SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008']"
            ),
        )

    def test_saved_contact_with_an_extra_code_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(
                contact_codes=[
                    FakeContactCode(
                        code="008",
                        revision_number="7100",
                        field_values={"status_008": "002", "location_008": "Office"},
                    ),
                    FakeContactCode(
                        code="301",
                        revision_number="7101",
                        field_values={"interviewNotes_301": "<p>Earlier notes.</p>"},
                    ),
                ]
            ),
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Saved contact's detail page differs in fields ['contactCodes']"
            ),
        )

    def test_saved_contact_with_codes_in_another_order_raises_unknown_outcome(
        self,
    ) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(
                contact_codes=[
                    FakeContactCode(
                        code="008",
                        revision_number="7100",
                        field_values={"status_008": "002", "location_008": "Office"},
                    ),
                    FakeContactCode(
                        code="043",
                        revision_number="7101",
                        field_values={
                            "verificationType": "6",
                            "employerName": "Acme Diner",
                        },
                    ),
                ]
            ),
            contact_codes=[EMPLOYMENT_VERIFICATION, EQUIPMENT],
            expected_cause=(
                "Saved contact's detail page differs in fields ['contactCodes', "
                "'SCRNEXTN_SUBEXTN_000_contactCodes_043_verificationType', "
                "'SCRNEXTN_SUBEXTN_000_contactCodes_043_employerName', "
                "'SCRNEXTN_SUBEXTN_001_contactCodes_008_status_008', "
                "'SCRNEXTN_SUBEXTN_001_contactCodes_008_location_008']"
            ),
        )

    def test_saved_code_input_mismatch_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(
                contact_codes=[
                    FakeContactCode(
                        code="008",
                        revision_number="7100",
                        field_values={
                            "status_008": "002",
                            "location_008": "Front desk",
                        },
                    ),
                ]
            ),
            contact_codes=[EQUIPMENT],
            expected_cause=(
                "Saved contact's detail page differs in fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_008_location_008']"
            ),
        )

    def test_saved_code_date_mismatch_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(
                contact_codes=[
                    FakeContactCode(
                        code="035",
                        revision_number="7100",
                        field_values={
                            "dateServed_035": "03/16/2030",
                            "reason_035": "<p>Report to the office weekly.</p>",
                        },
                    ),
                ]
            ),
            contact_codes=[DIRECTIVE_LAWFUL_ORDER],
            expected_cause=(
                "Saved contact's detail page differs in fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_035_dateServed_035']"
            ),
        )

    def test_saved_code_rich_text_mismatch_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=_equipment_detail_page(
                contact_codes=[
                    FakeContactCode(
                        code="101",
                        revision_number="7100",
                        field_values={
                            "briefSummary_101": "<p>Reviewed curfew & travel rules.</p>"
                        },
                    ),
                ]
            ),
            contact_codes=[VERBAL_REVIEW_OF_RULES],
            expected_cause=(
                "Saved contact's detail page differs in fields "
                "['SCRNEXTN_SUBEXTN_000_contactCodes_101_briefSummary_101']"
            ),
        )

    def test_detail_page_repeating_a_textarea_raises_unknown_outcome(self) -> None:
        self._assert_saved_contact_check_fails(
            detail_page=DETAIL_PAGE.replace(
                "</form>",
                "<textarea name='contactComments'></textarea></form>",
            ),
            contact_codes=[],
            expected_cause="Page repeats textareas ['contactComments']",
        )

    def test_detail_page_repeating_an_unchecked_textarea_saves(self) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": DETAIL_PAGE.replace(
                    "</form>",
                    "<textarea name='otherNotes'>A</textarea>"
                    "<textarea name='otherNotes'>B</textarea></form>",
                ),
            }
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(FORM)

        self.assertTrue(is_contact_added)

    def test_detail_page_textarea_with_data_name_attribute_is_not_compared(
        self,
    ) -> None:
        self._serve(
            pages_by_option={
                **PAGES_BY_OPTION,
                "detail": DETAIL_PAGE.replace(
                    "</form>",
                    "<textarea data-name='contactComments'>Other</textarea></form>",
                ),
            }
        )

        with self.client.offender_session(offender_id=OFFENDER_ID):
            is_contact_added = self.client.add_contact(FORM)

        self.assertTrue(is_contact_added)
