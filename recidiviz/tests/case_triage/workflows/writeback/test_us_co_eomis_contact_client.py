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
from datetime import datetime, timezone
from unittest import TestCase, mock
from urllib.parse import parse_qs, parse_qsl, urlparse

import attr
import requests
import responses
from requests import PreparedRequest

from recidiviz.case_triage.workflows.writeback.us_co_contact_note_writeback_error import (
    UsCoContactNoteWritebackError,
)
from recidiviz.case_triage.workflows.writeback.us_co_eomis_contact_client import (
    UsCoEomisContactClient,
    UsCoSupervisionContactForm,
    format_contact_comments,
)
from recidiviz.case_triage.workflows.writeback.us_co_supervision_contact_options import (
    UsCoContactLocation,
    UsCoContactMethod,
    UsCoEmploymentStatus,
)
from recidiviz.tests.eomis.us_co.fake_eomis import (
    FAKE_CONTACT_UUID,
    FakeContactRow,
    contact_detail_html,
    contact_form_html,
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

# Every page one contact note write reads, keyed by the option that requests it.
# A list holds the pages for successive requests, the last repeating.
PAGES_BY_OPTION: dict[str, str | list[str]] = {
    "browse": contact_listing_html(
        LISTING_PAGE_ONE_ROWS, total_rows=6, is_entire_list=False
    ),
    "prepareToAdd": contact_form_html(contact_type="", revision_number=None),
    "contactTypeChosen": contact_form_html(contact_type="OV2", revision_number="2499"),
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
        pages_by_option: dict[str, str | list[str]],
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
        else:
            page = pages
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


class TestUsCoEomisContactClient(TestCase):
    """Tests for UsCoEomisContactClient against synthetic PPSS034 pages."""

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
        pages_by_option: dict[str, str | list[str]],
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
                "detail": contact_form_html(contact_type="OV2", revision_number="2499"),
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
                    contact_type="OV2", revision_number="2499"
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
                    contact_type="OV2", revision_number="2499"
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
                    contact_type="FC2", revision_number="2489"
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
                    contact_type="OV2", revision_number="2499"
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
                    contact_type="OV2", revision_number="2499"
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
                    contact_type="OV2", revision_number="2499"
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
