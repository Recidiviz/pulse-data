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
"""Tests for the REST transport."""
import base64
from unittest import TestCase
from unittest.mock import MagicMock, call, patch

import freezegun
import requests
import responses

from recidiviz.case_triage.workflows.writeback.transports.rest import (
    BasicAuth,
    BearerTokenLoginAuth,
    RestTransport,
    RestTransportConfig,
    TokenHeaderAuth,
)
from recidiviz.common.http import HttpMethod

MODULE = "recidiviz.case_triage.workflows.writeback.transports.rest"

FAKE_URL = "http://fake-url.com"
FAKE_CREDENTIAL = "my-secret-key"

BASIC_CONFIG = RestTransportConfig(
    system_name="TEST_SYSTEM",
    url_secret="test_url",
    credential_secret="test_key",
    test_url_secret="test_url_test",
    auth_strategy=BasicAuth(),
)

TOKEN_CONFIG = RestTransportConfig(
    system_name="TEST_SYSTEM",
    url_secret="test_url",
    credential_secret="test_key",
    test_url_secret="test_url_test",
    auth_strategy=TokenHeaderAuth("X-Api-Key"),
)

FAKE_LOGIN_CREDENTIAL = '{"username": "SVCACCT", "password": "not-a-real-password"}'
FAKE_TOKEN_URL = "http://fake-url.com/api/v1/Authentication/token"
FAKE_NOTE_URL = "http://fake-url.com/api/v1/Notes"


def _login_response_json(token: str) -> dict[str, str | int]:
    return {"token": token, "tokenType": "Bearer", "expiresIn": 1800}


def _bearer_config() -> RestTransportConfig:
    """Returns a config with its own BearerTokenLoginAuth, so no test sees a token
    another test cached."""
    return RestTransportConfig(
        system_name="TEST_SYSTEM",
        url_secret="test_url",
        credential_secret="test_key",
        test_url_secret="test_url_test",
        test_credential_secret="test_key_test",
        request_path="/Notes",
        auth_strategy=BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        ),
        http_method=HttpMethod.POST,
    )


def _bearer_secrets(secret_name: str) -> str:
    if secret_name in ("test_url", "test_url_test"):
        return "http://fake-url.com/api/v1"
    if secret_name in ("test_key", "test_key_test"):
        return FAKE_LOGIN_CREDENTIAL
    raise ValueError(f"Unexpected secret [{secret_name}]")


class TestBasicAuth(TestCase):
    def test_headers(self) -> None:
        auth = BasicAuth()
        result = auth.headers("my-key", FAKE_URL)
        expected = base64.b64encode(b"my-key").decode()
        self.assertEqual(result, {"Authorization": f"Basic {expected}"})


class TestTokenHeaderAuth(TestCase):
    def test_headers(self) -> None:
        auth = TokenHeaderAuth("Recidiviz-Credential-Token")
        result = auth.headers("my-key", FAKE_URL)
        self.assertEqual(result, {"Recidiviz-Credential-Token": "my-key"})


class TestBearerTokenLoginAuth(TestCase):
    """Tests for BearerTokenLoginAuth"""

    def test_headers_logs_in_with_credential(self) -> None:
        auth = BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1"))
            result = auth.headers(FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1")
            login_body = rsps.calls[0].request.body

        self.assertEqual({"Authorization": "Bearer jwt-1"}, result)
        self.assertEqual(FAKE_LOGIN_CREDENTIAL, login_body)

    def test_headers_reuses_token_until_shortly_before_expiry(self) -> None:
        auth = BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        )
        with freezegun.freeze_time("2026-11-18T12:00:00Z") as frozen_time:
            with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
                rsps.add(
                    responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1")
                )
                rsps.add(
                    responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-2")
                )
                first = auth.headers(
                    FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1"
                )
                # 29 minutes later, within the 30 minute token's last minute.
                frozen_time.move_to("2026-11-18T12:28:59Z")
                second = auth.headers(
                    FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1"
                )
                frozen_time.move_to("2026-11-18T12:29:00Z")
                third = auth.headers(
                    FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1"
                )

        self.assertEqual(
            [
                {"Authorization": "Bearer jwt-1"},
                {"Authorization": "Bearer jwt-1"},
                {"Authorization": "Bearer jwt-2"},
            ],
            [first, second, third],
        )

    def test_discard_cached_auth_forces_new_login(self) -> None:
        auth = BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1"))
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-2"))
            auth.headers(FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1")
            can_retry = auth.discard_cached_auth(
                FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1"
            )
            result = auth.headers(FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1")

        self.assertTrue(can_retry)
        self.assertEqual({"Authorization": "Bearer jwt-2"}, result)

    def test_failed_login_raises(self) -> None:
        auth = BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(
                responses.POST,
                FAKE_TOKEN_URL,
                status=401,
                json={"code": "INVALID_CREDENTIALS"},
            )
            with self.assertRaises(requests.exceptions.HTTPError):
                auth.headers(FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1")

    def test_non_bearer_token_type_raises(self) -> None:
        auth = BearerTokenLoginAuth(
            login_path="/Authentication/token", timeout_seconds=60
        )
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(
                responses.POST,
                FAKE_TOKEN_URL,
                json={"token": "jwt-1", "tokenType": "MAC", "expiresIn": 1800},
            )
            with self.assertRaisesRegex(
                ValueError,
                r"^Expected a Bearer token from \[/Authentication/token\], got "
                r"token type \[MAC\]$",
            ):
                auth.headers(FAKE_LOGIN_CREDENTIAL, "http://fake-url.com/api/v1")


class TestRestTransport(TestCase):
    "Tests for RestTransport"

    @patch(f"{MODULE}.get_secret")
    def test_missing_secrets_raises(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = None
        with self.assertRaises(EnvironmentError):
            RestTransport(BASIC_CONFIG, use_test_url=False)

    @patch(f"{MODULE}.get_secret")
    def test_use_test_url(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        RestTransport(BASIC_CONFIG, use_test_url=True)
        # First call should be for test_url_secret, second for credential_secret
        mock_get_secret.assert_any_call("test_url_test")
        mock_get_secret.assert_any_call("test_key")

    @patch(f"{MODULE}.get_secret")
    def test_use_production_url(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        RestTransport(BASIC_CONFIG, use_test_url=False)
        mock_get_secret.assert_any_call("test_url")
        mock_get_secret.assert_any_call("test_key")

    @patch(f"{MODULE}.get_secret")
    def test_send_success(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, json={"status": "OK"})
            transport.send('{"key": "value"}')

    @patch(f"{MODULE}.get_secret")
    def test_send_http_error(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, status=500)
            with self.assertRaises(requests.exceptions.HTTPError):
                transport.send('{"key": "value"}')

    @patch(f"{MODULE}.get_secret")
    def test_send_http_error_logs_failure(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, status=500, body="Fail : D005 timeout")
            with self.assertLogs(level="ERROR") as logs:
                with self.assertRaises(requests.exceptions.HTTPError):
                    transport.send('{"key": "value"}')
        self.assertEqual(1, len(logs.output))
        self.assertRegex(
            logs.output[0],
            r"^ERROR:root:Request to TEST_SYSTEM failed with code 500 in [0-9.]+ "
            r"seconds: Fail : D005 timeout$",
        )

    @patch(f"{MODULE}.get_secret")
    def test_send_returns_rejection_status_without_logging_body(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.return_value = FAKE_URL
        config = RestTransportConfig(
            system_name="TEST_SYSTEM",
            url_secret="test_url",
            credential_secret="test_key",
            test_url_secret="test_url_test",
            auth_strategy=BasicAuth(),
            rejection_status_codes=frozenset({400}),
        )
        transport = RestTransport(config, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, status=400, body="Rejected record 12345")
            with self.assertLogs(level="INFO") as logs:
                response = transport.send('{"key": "value"}')
        self.assertEqual(400, response.status_code)
        self.assertEqual("Rejected record 12345", response.text)
        self.assertEqual(1, len(logs.output))
        self.assertRegex(
            logs.output[0],
            r"^INFO:root:Request to TEST_SYSTEM completed with status code 400 in "
            r"[0-9.]+ seconds$",
        )

    @patch(f"{MODULE}.get_secret")
    def test_send_connection_error(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, body=ConnectionRefusedError())
            with self.assertRaises(ConnectionRefusedError):
                transport.send('{"key": "value"}')

    @patch(f"{MODULE}.get_secret")
    def test_send_with_token_auth(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(TOKEN_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, json={"status": "OK"})
            transport.send('{"key": "value"}')
            # Verify the custom header was sent
            self.assertEqual(rsps.calls[0].request.headers["X-Api-Key"], FAKE_URL)

    @patch(f"{MODULE}.get_secret")
    def test_send_with_log_context(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, json={"status": "OK"})
            # Should not raise — log_context is just for logging
            transport.send('{"key": "value"}', log_context="page 3")

    @patch(f"{MODULE}.get_secret")
    def test_send_returns_response(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.return_value = FAKE_URL
        transport = RestTransport(BASIC_CONFIG, use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.PUT, FAKE_URL, json={"isSuccess": True})
            response = transport.send('{"key": "value"}')

        self.assertEqual({"isSuccess": True}, response.json())

    @patch(f"{MODULE}.get_secret")
    def test_test_url_uses_test_credential_secret(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.side_effect = _bearer_secrets
        RestTransport(_bearer_config(), use_test_url=True)

        self.assertEqual(
            [call("test_url_test"), call("test_key_test")],
            mock_get_secret.call_args_list,
        )

    @patch(f"{MODULE}.get_secret")
    def test_send_with_bearer_login_posts_to_request_path(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.side_effect = _bearer_secrets
        transport = RestTransport(_bearer_config(), use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1"))
            rsps.add(responses.POST, FAKE_NOTE_URL, json={"isSuccess": True})
            transport.send('{"comment": "Officer will complete VOP."}')
            note_request = rsps.calls[1].request

        self.assertEqual(FAKE_NOTE_URL, note_request.url)
        self.assertEqual("Bearer jwt-1", note_request.headers["Authorization"])

    @patch(f"{MODULE}.get_secret")
    def test_send_logs_in_again_after_revoked_token(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.side_effect = _bearer_secrets
        transport = RestTransport(_bearer_config(), use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1"))
            rsps.add(responses.POST, FAKE_NOTE_URL, status=401)
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-2"))
            rsps.add(responses.POST, FAKE_NOTE_URL, json={"isSuccess": True})
            response = transport.send('{"comment": "Officer will complete VOP."}')
            authorization_headers = [
                c.request.headers["Authorization"]
                for c in rsps.calls
                if c.request.url == FAKE_NOTE_URL
            ]

        self.assertEqual({"isSuccess": True}, response.json())
        self.assertEqual(["Bearer jwt-1", "Bearer jwt-2"], authorization_headers)

    @patch(f"{MODULE}.get_secret")
    def test_send_retries_revoked_token_only_once(
        self, mock_get_secret: MagicMock
    ) -> None:
        mock_get_secret.side_effect = _bearer_secrets
        transport = RestTransport(_bearer_config(), use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-1"))
            rsps.add(responses.POST, FAKE_NOTE_URL, status=401)
            rsps.add(responses.POST, FAKE_TOKEN_URL, json=_login_response_json("jwt-2"))
            rsps.add(responses.POST, FAKE_NOTE_URL, status=401)
            with self.assertRaises(requests.exceptions.HTTPError):
                transport.send('{"comment": "Officer will complete VOP."}')

    @patch(f"{MODULE}.get_secret")
    def test_send_logs_failed_login(self, mock_get_secret: MagicMock) -> None:
        mock_get_secret.side_effect = _bearer_secrets
        transport = RestTransport(_bearer_config(), use_test_url=False)
        with responses.RequestsMock(assert_all_requests_are_fired=True) as rsps:
            rsps.add(
                responses.POST,
                FAKE_TOKEN_URL,
                status=423,
                body='{"code":"ACCOUNT_LOCKED"}',
            )
            with self.assertLogs(level="ERROR") as logs:
                with self.assertRaises(requests.exceptions.HTTPError):
                    transport.send('{"comment": "Officer will complete VOP."}')

        self.assertEqual(1, len(logs.output))
        self.assertRegex(
            logs.output[0],
            r"^ERROR:root:Request to TEST_SYSTEM failed with code 423 in [0-9.]+ "
            r'seconds: {"code":"ACCOUNT_LOCKED"}$',
        )
