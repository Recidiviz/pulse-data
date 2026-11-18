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
"""Tests for UsAzAcisClient and its ACIS page-parsing helpers."""
import re
from unittest import TestCase
from urllib.parse import parse_qs

import responses
from requests import PreparedRequest

from recidiviz.case_triage.workflows.writeback.us_az_acis_client import (
    UsAzAcisClient,
    UsAzAcisCredentials,
    UsAzAcisEnvironment,
    UsAzAcisError,
    add_case_note_url,
    case_note_save_form_data,
    form_fields,
)

PORTAL = "https://adcportal.azcorrections.gov/"
# The portal path for https://train.aims2.us.
TRAINING = PORTAL + "f5-w-68747470733a2f2f747261696e2e61696d73322e7573$$/"

LOGIN_PAGE_HTML = """
<form method="post" action="./Login_mi-ui.aspx?ReturnUrl=%2F">
  <input type="hidden" name="__VIEWSTATE" value="login-viewstate" />
  <input type="hidden" name="__EVENTVALIDATION" value="login-validation" />
  <input type="text" name="txtUsername" />
  <input type="password" name="txtPassword" />
  <input type="submit" name="btnLogin" value="Login" />
  <input type="submit" name="btnForgotPassword" value="Forgot Password" />
</form>
"""

DASHBOARD_HTML = """
<form method="post" action="./ActionQueueDashboard.aspx">
  <input type="hidden" name="__EVENTTARGET" value="" />
  <input type="hidden" name="__VIEWSTATE" value="dashboard-viewstate" />
  <input type="text" name="ctl00$quickSearchToAppArea$txtAdcNumber" value="" />
  <select name="ctl00$quickSearchToAppArea$ddlAppAreas">
    <option value="DOC_DOCUMENTS">Documents</option>
    <option value="DOC_INTAKE_INTERVIEW">Inmate Offender Profile</option>
  </select>
  <select name="ctl00$main$ddlCaseManager" disabled="disabled">
    <option value="1">Case manager</option>
  </select>
</form>
"""

PROFILE_PAGE_HTML = """
<ul>
  <li><a href="f5-w-doubledot/NotesAlerts/CaseNoteDetail.aspx?id=alert-1">
    <span>Add Case Note</span></a></li>
  <li><a href="f5-w-doubledot/CommunityCorrectionsOMS/OMS_ViewCaseNote.aspx?personId=p1">
    <span>View</span></a></li>
  <li><a href="f5-w-doubledot/CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&amp;CaseNoteId=n1">
    <span>Add Case Note</span></a></li>
</ul>
"""

CASE_NOTE_PAGE_HTML = """
<form method="post" action="./OMS_CaseNote.aspx?personId=p1&amp;CaseNoteId=n1">
  <input type="hidden" name="__EVENTTARGET" value="" />
  <input type="hidden" name="__VIEWSTATE" value="note-viewstate" />
  <input type="hidden" name="ctl00$hdToken" value="token-1" />
  <input type="hidden" name="ctl00$hfMiMontorIsDirty" value="N" />
  <table>
    <tr>
      <td><input id="ctl00_main_chkListContactcode_0" type="checkbox"
                 name="ctl00$main$chkListContactcode$0" />
          <label for="ctl00_main_chkListContactcode_0">Attempt</label></td>
      <td><input id="ctl00_main_chkListContactcode_4" type="checkbox"
                 name="ctl00$main$chkListContactcode$4" />
          <label for="ctl00_main_chkListContactcode_4">Face to Face</label></td>
      <td><input id="ctl00_main_chkListContactcode_11" type="checkbox"
                 name="ctl00$main$chkListContactcode$11" />
          <label for="ctl00_main_chkListContactcode_11">Residence</label></td>
    </tr>
  </table>
  <select name="ctl00$main$ddlNoteType">
    <option selected="selected" value="0">--- Please Select ---</option>
    <option value="16673">Contact  Visit</option>
    <option value="16729">Field Visit</option>
  </select>
  <textarea name="ctl00$main$txtComment"></textarea>
  <a id="ctl00_main_bntSave" href="javascript:void(0)">Save</a>
</form>
"""

SAVED_RESPONSE = "1|#||4|120|updatePanel|ctl00_main_UpCaseNote|The Case note is saved|"
ERROR_RESPONSE = "1|#||4|23|pageRedirect||%2fglobalexception.aspx|"

CREDENTIALS = UsAzAcisCredentials(
    portal_username="portal-user",
    portal_password="portal-pass",
    acis_username="acis-user",
    acis_password="acis-pass",
)


def _exact(url: str) -> re.Pattern:
    return re.compile(re.escape(url) + "$")


def _form_body(request: PreparedRequest) -> dict[str, str]:
    body = request.body
    if isinstance(body, bytes):
        body = body.decode()
    return {k: v[0] for k, v in parse_qs(str(body), keep_blank_values=True).items()}


class TestFormFields(TestCase):
    """Tests for form_fields."""

    def test_skips_buttons_disabled_fields_and_unchecked_checkboxes(self) -> None:
        self.assertEqual(
            {
                "__EVENTTARGET": "",
                "__VIEWSTATE": "dashboard-viewstate",
                "ctl00$quickSearchToAppArea$txtAdcNumber": "",
                "ctl00$quickSearchToAppArea$ddlAppAreas": "DOC_DOCUMENTS",
            },
            form_fields(page_html=DASHBOARD_HTML),
        )

    def test_page_without_form_raises(self) -> None:
        with self.assertRaisesRegex(
            UsAzAcisError, r"^Expected a <form> on the ACIS page, found none$"
        ):
            form_fields(page_html="<html><body>Session expired</body></html>")


class TestAddCaseNoteUrl(TestCase):
    """Tests for add_case_note_url."""

    def test_follows_community_corrections_link_and_undoes_portal_rewriting(
        self,
    ) -> None:
        self.assertEqual(
            TRAINING
            + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1",
            add_case_note_url(
                profile_page_html=PROFILE_PAGE_HTML,
                profile_page_url=TRAINING
                + "f5-h-$$/f5-h-$$/Intake/IntakeInterview.aspx?personid=p1",
            ),
        )

    def test_missing_link_raises(self) -> None:
        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ACIS profile page has no Community Corrections \[Add Case Note\] link$",
        ):
            add_case_note_url(
                profile_page_html="<ul></ul>",
                profile_page_url=TRAINING + "Intake/IntakeInterview.aspx",
            )


class TestCaseNoteSaveFormData(TestCase):
    """Tests for case_note_save_form_data."""

    def test_sets_codes_note_type_body_and_async_postback_fields(self) -> None:
        self.assertEqual(
            {
                "__EVENTTARGET": "ctl00$main$bntSave",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": "note-viewstate",
                "__ASYNCPOST": "true",
                "ctl00$hdToken": "token-1",
                "ctl00$hfMiMontorIsDirty": "Y",
                "ctl00$Scriptmanager1": "ctl00$main$UpCaseNote|ctl00$main$bntSave",
                "ctl00$main$chkListContactcode$4": "on",
                "ctl00$main$chkListContactcode$11": "on",
                "ctl00$main$ddlNoteType": "16729",
                "ctl00$main$txtComment": "Met with client at home.",
            },
            case_note_save_form_data(
                case_note_page_html=CASE_NOTE_PAGE_HTML,
                contact_code_labels=["Face to Face", "Residence"],
                note_type_label="Field Visit",
                note_body="Met with client at home.",
            ),
        )

    def test_matches_note_type_label_with_double_space(self) -> None:
        data = case_note_save_form_data(
            case_note_page_html=CASE_NOTE_PAGE_HTML,
            contact_code_labels=["Attempt"],
            note_type_label="Contact Visit",
            note_body="Left a voicemail.",
        )
        self.assertEqual("16673", data["ctl00$main$ddlNoteType"])

    def test_unknown_contact_code_raises(self) -> None:
        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ACIS case note page has no contact code \[School\]\. "
            r"Found: \['Attempt', 'Face to Face', 'Residence'\]$",
        ):
            case_note_save_form_data(
                case_note_page_html=CASE_NOTE_PAGE_HTML,
                contact_code_labels=["School"],
                note_type_label="Field Visit",
                note_body="Met with client at home.",
            )

    def test_unknown_note_type_raises(self) -> None:
        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ACIS case note page has no note type \[Warrant\]\. "
            r"Found: \['--- Please Select ---', 'Contact Visit', 'Field Visit'\]$",
        ):
            case_note_save_form_data(
                case_note_page_html=CASE_NOTE_PAGE_HTML,
                contact_code_labels=["Residence"],
                note_type_label="Warrant",
                note_body="Met with client at home.",
            )


class TestUsAzAcisClient(TestCase):
    """Tests for UsAzAcisClient.insert_case_note against fake ADC portal and ACIS
    pages."""

    def setUp(self) -> None:
        self.mock_responses = responses.RequestsMock(
            assert_all_requests_are_fired=False
        )
        self.mock_responses.start()
        self.addCleanup(self.mock_responses.stop)
        self.addCleanup(self.mock_responses.reset)

    def _register_portal_and_acis(
        self, *, portal_login_redirect: str, save_response: str
    ) -> None:
        """Registers responses for every portal and ACIS request in one insert, with
        the portal login redirecting to portal_login_redirect and the case note save
        returning save_response."""
        add = self.mock_responses.add
        add(responses.GET, _exact(PORTAL), body="<html></html>")
        add(
            responses.POST,
            _exact(PORTAL + "my.policy"),
            status=302,
            headers={"Location": portal_login_redirect},
        )
        add(responses.GET, _exact(PORTAL + "vdesk/webtop.eui"), body="<html></html>")
        add(responses.GET, _exact(PORTAL + "my.policy?error=1"), body="<html></html>")
        add(
            responses.GET,
            _exact(TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
            body=LOGIN_PAGE_HTML,
        )
        add(
            responses.POST,
            _exact(TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
            status=302,
            headers={"Location": TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"},
        )
        add(
            responses.GET,
            _exact(TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
            body=DASHBOARD_HTML,
        )
        add(
            responses.POST,
            _exact(TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
            status=302,
            headers={
                "Location": TRAINING + "f5-h-$$/Intake/IntakeInterview.aspx?personid=p1"
            },
        )
        add(
            responses.GET,
            _exact(TRAINING + "f5-h-$$/Intake/IntakeInterview.aspx?personid=p1"),
            body=PROFILE_PAGE_HTML,
        )
        add(
            responses.GET,
            _exact(
                TRAINING
                + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1"
            ),
            body=CASE_NOTE_PAGE_HTML,
        )
        add(
            responses.POST,
            _exact(
                TRAINING
                + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1"
                + ";F5_origin=68747470733a2f2f747261696e2e61696d73322e7573&F5CH=I"
            ),
            body=save_response,
        )
        add(responses.GET, _exact(PORTAL + "vdesk/hangup.php3"), body="")

    def _insert(self) -> None:
        UsAzAcisClient(
            environment=UsAzAcisEnvironment.TRAINING, credentials=CREDENTIALS
        ).insert_case_note(
            adc_number="1234567",
            contact_code_labels=["Face to Face", "Residence"],
            note_type_label="Field Visit",
            note_body="Met with client at home.",
        )

    def test_insert_case_note_walks_portal_and_acis_pages(self) -> None:
        self._register_portal_and_acis(
            portal_login_redirect=PORTAL + "vdesk/webtop.eui",
            save_response=SAVED_RESPONSE,
        )

        self._insert()

        calls = self.mock_responses.calls
        self.assertEqual(
            [
                ("GET", PORTAL),
                ("POST", PORTAL + "my.policy"),
                ("GET", PORTAL + "vdesk/webtop.eui"),
                ("GET", TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
                ("POST", TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
                ("GET", TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
                ("POST", TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
                ("GET", TRAINING + "f5-h-$$/Intake/IntakeInterview.aspx?personid=p1"),
                (
                    "GET",
                    TRAINING
                    + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1",
                ),
                (
                    "POST",
                    TRAINING
                    + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1"
                    + ";F5_origin=68747470733a2f2f747261696e2e61696d73322e7573&F5CH=I",
                ),
                ("GET", PORTAL + "vdesk/hangup.php3"),
            ],
            [(call.request.method, call.request.url) for call in calls],
        )
        self.assertEqual(
            {"username": "portal-user", "password": "portal-pass"},
            _form_body(calls[1].request),
        )
        self.assertEqual(
            {
                "__VIEWSTATE": "login-viewstate",
                "__EVENTVALIDATION": "login-validation",
                "txtUsername": "acis-user",
                "txtPassword": "acis-pass",
                "btnLogin": "Login",
            },
            _form_body(calls[4].request),
        )
        self.assertEqual(
            {
                "__EVENTTARGET": "ctl00$quickSearchToAppArea$lbtnQuickSearch",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": "dashboard-viewstate",
                "ctl00$quickSearchToAppArea$txtAdcNumber": "1234567",
                "ctl00$quickSearchToAppArea$ddlAppAreas": "DOC_INTAKE_INTERVIEW",
            },
            _form_body(calls[6].request),
        )
        self.assertEqual(
            {
                "__EVENTTARGET": "ctl00$main$bntSave",
                "__EVENTARGUMENT": "",
                "__VIEWSTATE": "note-viewstate",
                "__ASYNCPOST": "true",
                "ctl00$hdToken": "token-1",
                "ctl00$hfMiMontorIsDirty": "Y",
                "ctl00$Scriptmanager1": "ctl00$main$UpCaseNote|ctl00$main$bntSave",
                "ctl00$main$chkListContactcode$4": "on",
                "ctl00$main$chkListContactcode$11": "on",
                "ctl00$main$ddlNoteType": "16729",
                "ctl00$main$txtComment": "Met with client at home.",
            },
            _form_body(calls[9].request),
        )
        self.assertEqual("Delta=true", calls[9].request.headers["X-MicrosoftAjax"])
        self.assertIn("Chrome", calls[9].request.headers["User-Agent"])

    def test_unconfirmed_save_raises_and_logs_out(self) -> None:
        self._register_portal_and_acis(
            portal_login_redirect=PORTAL + "vdesk/webtop.eui",
            save_response=ERROR_RESPONSE,
        )

        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ACIS did not confirm the case note save with \[The Case note is saved\]\. "
            r"Redirected to: \[%2fglobalexception\.aspx\]$",
        ):
            self._insert()
        self.assertEqual(
            PORTAL + "vdesk/hangup.php3", self.mock_responses.calls[-1].request.url
        )

    def test_failed_portal_login_raises(self) -> None:
        self._register_portal_and_acis(
            portal_login_redirect=PORTAL + "my.policy?error=1",
            save_response=SAVED_RESPONSE,
        )

        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ADC portal login did not reach the webtop\. Check the portal "
            r"credentials\.$",
        ):
            self._insert()

    def test_check_case_note_stops_before_save_and_logs_out(self) -> None:
        self._register_portal_and_acis(
            portal_login_redirect=PORTAL + "vdesk/webtop.eui",
            save_response=SAVED_RESPONSE,
        )

        UsAzAcisClient(
            environment=UsAzAcisEnvironment.TRAINING, credentials=CREDENTIALS
        ).check_case_note(
            adc_number="1234567",
            contact_code_labels=["Face to Face", "Residence"],
            note_type_label="Field Visit",
            note_body="Met with client at home.",
        )

        self.assertEqual(
            [
                ("GET", PORTAL),
                ("POST", PORTAL + "my.policy"),
                ("GET", PORTAL + "vdesk/webtop.eui"),
                ("GET", TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
                ("POST", TRAINING + "Login_mi-ui.aspx?ReturnUrl=%2F"),
                ("GET", TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
                ("POST", TRAINING + "f5-h-$$/ActionQueueDashboard.aspx"),
                ("GET", TRAINING + "f5-h-$$/Intake/IntakeInterview.aspx?personid=p1"),
                (
                    "GET",
                    TRAINING
                    + "CommunityCorrectionsOMS/OMS_CaseNote.aspx?personId=p1&CaseNoteId=n1",
                ),
                ("GET", PORTAL + "vdesk/hangup.php3"),
            ],
            [
                (call.request.method, call.request.url)
                for call in self.mock_responses.calls
            ],
        )

    def test_check_case_note_unknown_label_raises_and_logs_out(self) -> None:
        self._register_portal_and_acis(
            portal_login_redirect=PORTAL + "vdesk/webtop.eui",
            save_response=SAVED_RESPONSE,
        )

        with self.assertRaisesRegex(
            UsAzAcisError,
            r"^ACIS case note page has no note type \[Home Visit\]\. Found: ",
        ):
            UsAzAcisClient(
                environment=UsAzAcisEnvironment.TRAINING, credentials=CREDENTIALS
            ).check_case_note(
                adc_number="1234567",
                contact_code_labels=["Residence"],
                note_type_label="Home Visit",
                note_body="Met with client at home.",
            )
        self.assertEqual(
            PORTAL + "vdesk/hangup.php3", self.mock_responses.calls[-1].request.url
        )

    def test_note_body_over_limit_raises_before_any_request(self) -> None:
        with self.assertRaisesRegex(
            ValueError,
            r"^Case note body has \[2001\] characters; ACIS allows at most \[2000\]$",
        ):
            UsAzAcisClient(
                environment=UsAzAcisEnvironment.TRAINING, credentials=CREDENTIALS
            ).insert_case_note(
                adc_number="1234567",
                contact_code_labels=["Residence"],
                note_type_label="Field Visit",
                note_body="a" * 2001,
            )
        self.assertEqual(0, len(self.mock_responses.calls))


class TestUsAzAcisEnvironment(TestCase):
    """Tests for UsAzAcisEnvironment."""

    def test_portal_base_urls(self) -> None:
        self.assertEqual(TRAINING, UsAzAcisEnvironment.TRAINING.portal_base_url)
        self.assertEqual(
            PORTAL + "f5-w-68747470733a2f2f61696d73322e7573$$/",
            UsAzAcisEnvironment.PRODUCTION.portal_base_url,
        )
