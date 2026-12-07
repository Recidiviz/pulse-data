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
"""Tests for RecidivizSFTPHook"""
# pylint: disable=protected-access
import base64
import hashlib
import io
import json
import logging
import socket
import unittest
from typing import Any
from unittest.mock import MagicMock, create_autospec, patch

import paramiko
from airflow.models import Connection
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from paramiko.kex_gex import KexGexSHA256

from recidiviz.airflow.dags.hooks.sftp_hook import (
    DEFAULT_SFTP_SSH_PROFILE,
    SFTP_CONNECTION_DIAGNOSTICS_LOG_PREFIX,
    SFTP_SOCKET_PACKET_READ_TIMEOUT,
    STATE_SFTP_SSH_PROFILES,
    KexRecordingTransport,
    RecidivizSFTPHook,
    SftpSshProfile,
    get_sftp_ssh_profile,
)
from recidiviz.common.constants.states import StateCode
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING

_HOOK_MODULE = "recidiviz.airflow.dags.hooks.sftp_hook"
_CONN_ID = "us_xx_sftp_conn_id"
_HOST = "sftp.us-xx.example.com"
_PORT = 2222
_LOGIN = "test_user"
_PASSWORD = "test_password"
_TRANSPORT_KWARGS = {"disabled_algorithms": {"pubkeys": ["rsa-sha2-512"]}}
# A profile for US_YY, the second test state, that turns off post-quantum key
# exchange and offers only P-384.
_US_YY_PROFILE = SftpSshProfile(
    kex_algorithms=("ecdh-sha2-nistp384",), offers_post_quantum_kex=False
)
# A project outside HOST_KEY_ENFORCED_PROJECTS, where host key problems only warn.
_UNENFORCED_PROJECT = "recidiviz-unit-test"


def _serialize_private_key(key: paramiko.RSAKey) -> str:
    buffer = io.StringIO()
    key.write_private_key(buffer)
    return buffer.getvalue()


def _host_key_extra(key: paramiko.PKey) -> str:
    return f"{key.get_name()} {key.get_base64()}"


def _openssh_sha256_fingerprint(key: paramiko.PKey) -> str:
    digest = hashlib.sha256(key.asbytes()).digest()
    return "SHA256:" + base64.b64encode(digest).decode().rstrip("=")


def _generate_ed25519_host_key() -> paramiko.Ed25519Key:
    public_bytes = (
        Ed25519PrivateKey.generate()
        .public_key()
        .public_bytes(Encoding.Raw, PublicFormat.Raw)
    )
    message = paramiko.Message()
    message.add_string("ssh-ed25519")
    message.add_string(public_bytes)
    return paramiko.Ed25519Key(data=message.asbytes())


class RecidivizSFTPHookTest(unittest.TestCase):
    """Tests for RecidivizSFTPHook"""

    private_key: paramiko.RSAKey
    server_host_key: paramiko.RSAKey
    other_host_key: paramiko.RSAKey

    @classmethod
    def setUpClass(cls) -> None:
        cls.private_key = paramiko.RSAKey.generate(bits=2048)
        cls.server_host_key = paramiko.RSAKey.generate(bits=2048)
        cls.other_host_key = paramiko.RSAKey.generate(bits=2048)

    def setUp(self) -> None:
        self.transport_patcher = patch(f"{_HOOK_MODULE}.KexRecordingTransport")
        self.mock_transport_cls = self.transport_patcher.start()
        self.mock_transport = self.mock_transport_cls.return_value
        self.mock_transport.auth_publickey.return_value = []
        self.mock_transport.remote_version = "SSH-2.0-OpenSSH_9.6"
        self.mock_transport.server_kex_algorithms = [
            "mlkem768x25519-sha256",
            "ecdh-sha2-nistp384",
            "kex-strict-s-v00@openssh.com",
        ]
        self.mock_transport.server_host_key_algorithms = [
            "rsa-sha2-512",
            "ssh-ed25519",
        ]
        self.mock_transport.server_ciphers = ["aes256-ctr", "aes128-ctr"]
        self.mock_transport.server_macs = ["hmac-sha2-512", "hmac-sha2-256"]
        self.mock_transport.server_extensions = {
            "server-sig-algs": b"ssh-ed25519,rsa-sha2-256,rsa-sha2-512"
        }
        self.mock_transport.negotiated_kex = "mlkem768x25519-sha256"
        self.mock_transport.host_key_type = "rsa-sha2-512"
        self.mock_transport.local_cipher = "aes256-ctr"
        self.mock_transport.local_mac = "hmac-sha2-512"
        self.mock_transport._agreed_pubkey_algorithm = "rsa-sha2-512"
        self.mock_transport.gex_modulus_bits = None

        self.from_transport_patcher = patch.object(
            paramiko.SFTPClient, "from_transport"
        )
        self.mock_from_transport = self.from_transport_patcher.start()
        self.mock_client = MagicMock()
        self.mock_from_transport.return_value = self.mock_client

        self.connection = self._build_connection(
            extra={"private_key": _serialize_private_key(self.private_key)}
        )
        self.get_connection_patcher = patch.object(
            RecidivizSFTPHook, "get_connection", side_effect=self._get_connection
        )
        self.mock_get_connection = self.get_connection_patcher.start()

        self.project_id_patcher = patch(
            f"{_HOOK_MODULE}.get_project_id", return_value=_UNENFORCED_PROJECT
        )
        self.mock_get_project_id = self.project_id_patcher.start()

    def tearDown(self) -> None:
        self.transport_patcher.stop()
        self.from_transport_patcher.stop()
        self.get_connection_patcher.stop()
        self.project_id_patcher.stop()

    def _get_connection(self, conn_id: str) -> Connection:
        self.assertEqual(_CONN_ID, conn_id)
        return self.connection

    @staticmethod
    def _build_connection(
        *, extra: dict[str, Any], port: int | None = _PORT
    ) -> Connection:
        connection = create_autospec(Connection, instance=True)
        connection.conn_id = _CONN_ID
        connection.host = _HOST
        connection.port = port
        connection.login = _LOGIN
        connection.password = _PASSWORD
        connection.extra = json.dumps(extra)
        connection.extra_dejson = extra
        return connection

    @staticmethod
    def _build_hook() -> RecidivizSFTPHook:
        return RecidivizSFTPHook(
            ssh_conn_id=_CONN_ID,
            state_code=StateCode.US_XX,
            transport_kwargs=_TRANSPORT_KWARGS,
        )

    def test_init(self) -> None:
        hook = self._build_hook()

        self.assertIsNone(hook.conn)
        self.assertEqual(_CONN_ID, hook.ssh_conn_id)
        self.assertEqual(DEFAULT_SFTP_SSH_PROFILE, hook._ssh_profile)
        self.assertEqual(
            _TRANSPORT_KWARGS,
            hook._transport_kwargs,
        )
        for logger_name in ["paramiko", "paramiko.sftp", "paramiko.transport"]:
            self.assertEqual(logging.DEBUG, logging.getLogger(logger_name).level)
        self.mock_transport_cls.assert_not_called()

    def test_get_conn_private_key_with_password_second_factor(self) -> None:
        self.mock_transport.auth_publickey.return_value = ["password"]

        client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.mock_transport.auth_publickey.assert_called_once()
        login, key = self.mock_transport.auth_publickey.call_args.args
        self.assertEqual(_LOGIN, login)
        self.assertEqual(self.private_key, key)
        self.mock_transport.auth_password.assert_not_called()

        self.mock_transport._send_message.assert_called_once()
        sent_message: paramiko.Message = (
            self.mock_transport._send_message.call_args.args[0]
        )
        message = paramiko.Message(sent_message.asbytes())
        self.assertEqual(paramiko.common.cMSG_USERAUTH_REQUEST, message.get_byte())
        self.assertEqual(_LOGIN, message.get_text())
        self.assertEqual("ssh-connection", message.get_text())
        self.assertEqual("password", message.get_text())
        self.assertFalse(message.get_boolean())
        self.assertEqual(_PASSWORD, message.get_text())
        self.assertEqual(b"", message.get_remainder())

        self.mock_from_transport.assert_called_once_with(self.mock_transport)

    def test_get_conn_private_key_no_next_steps(self) -> None:
        self.mock_transport.auth_publickey.return_value = []

        client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.mock_transport.auth_publickey.assert_called_once()
        self.mock_transport._send_message.assert_not_called()
        self.mock_transport.auth_password.assert_not_called()

    def test_get_conn_private_key_unknown_next_steps(self) -> None:
        self.mock_transport.auth_publickey.return_value = ["keyboard-interactive"]

        with self.assertRaises(ConnectionError) as e:
            self._build_hook().get_conn()

        self.assertIsInstance(e.exception.__cause__, ValueError)
        self.assertIn("keyboard-interactive", str(e.exception.__cause__))
        self.mock_transport._send_message.assert_not_called()
        self.mock_from_transport.assert_not_called()

    def test_get_conn_private_key_multiple_next_steps(self) -> None:
        self.mock_transport.auth_publickey.return_value = [
            "password",
            "keyboard-interactive",
        ]

        with self.assertRaises(ConnectionError) as e:
            self._build_hook().get_conn()

        self.assertIsInstance(e.exception.__cause__, ValueError)
        self.mock_transport._send_message.assert_not_called()

    def test_get_conn_password_only(self) -> None:
        self.connection = self._build_connection(extra={})

        client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.mock_transport.auth_password.assert_called_once_with(_LOGIN, _PASSWORD)
        self.mock_transport.auth_publickey.assert_not_called()
        self.mock_transport._send_message.assert_not_called()

    def test_inherited_methods_use_overridden_get_conn(self) -> None:
        self.connection = self._build_connection(extra={})
        self.mock_client.listdir.return_value = ["a", "b"]

        entries = self._build_hook().list_directory("/some/dir")

        self.assertEqual(["a", "b"], entries)
        self.mock_client.listdir.assert_called_once_with("/some/dir")
        self.mock_transport.auth_password.assert_called_once_with(_LOGIN, _PASSWORD)

    def test_get_conn_empty_private_key_uses_password(self) -> None:
        self.connection = self._build_connection(extra={"private_key": ""})

        self._build_hook().get_conn()

        self.mock_transport.auth_password.assert_called_once_with(_LOGIN, _PASSWORD)
        self.mock_transport.auth_publickey.assert_not_called()

    def test_get_conn_wraps_connect_error(self) -> None:
        self.mock_transport.connect.side_effect = paramiko.SSHException("boom")

        with self.assertRaises(ConnectionError) as e:
            self._build_hook().get_conn()

        self.assertIn("go/sftp-debugging", str(e.exception))
        self.assertIsInstance(e.exception.__cause__, paramiko.SSHException)
        self.mock_transport.auth_publickey.assert_not_called()

    def test_get_conn_wraps_auth_error(self) -> None:
        self.mock_transport.auth_publickey.side_effect = (
            paramiko.AuthenticationException("denied")
        )

        with self.assertRaises(ConnectionError) as e:
            self._build_hook().get_conn()

        self.assertIsInstance(e.exception.__cause__, paramiko.AuthenticationException)
        self.mock_from_transport.assert_not_called()

    def test_get_conn_no_client_created(self) -> None:
        self.mock_from_transport.return_value = None

        hook = self._build_hook()
        with self.assertRaisesRegex(
            ValueError, "Expected proper SFTP client to be created."
        ):
            hook.get_conn()

        self.assertIsNone(hook.conn)

    def test_get_conn_sets_socket_timeout(self) -> None:
        self._build_hook().get_conn()

        self.mock_client.sock.settimeout.assert_called_once_with(
            SFTP_SOCKET_PACKET_READ_TIMEOUT
        )

    def test_get_conn_caches_connection(self) -> None:
        hook = self._build_hook()

        first_client = hook.get_conn()
        second_client = hook.get_conn()

        self.assertIs(first_client, second_client)
        self.assertIs(self.mock_client, hook.conn)
        self.mock_transport_cls.assert_called_once()
        self.mock_transport.connect.assert_called_once()
        self.mock_from_transport.assert_called_once()

    def test_get_conn_passes_host_port_and_transport_kwargs(self) -> None:
        self._build_hook().get_conn()

        self.mock_transport_cls.assert_called_once_with(
            (_HOST, _PORT), **_TRANSPORT_KWARGS
        )

    def test_get_conn_defaults_port_to_22(self) -> None:
        self.connection = self._build_connection(extra={}, port=None)

        self._build_hook().get_conn()

        self.mock_transport_cls.assert_called_once_with(
            (_HOST, 22), **_TRANSPORT_KWARGS
        )

    def test_get_conn_does_not_enforce_configured_host_key(self) -> None:
        self.mock_transport.get_remote_server_key.return_value = self.server_host_key
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        self._build_hook().get_conn()

        self.mock_transport.connect.assert_called_once_with()
        self.mock_transport.get_remote_server_key.assert_called_once_with()

    def test_get_conn_without_host_key_warns(self) -> None:
        with self.assertLogs(level=logging.WARNING) as logs:
            client = self._build_hook().get_conn()

        self.assertEqual(1, len(logs.output))
        self.assertIn("No host_key configured for connection", logs.output[0])
        self.assertIn(_CONN_ID, logs.output[0])
        self.assertIs(self.mock_client, client)
        self.mock_transport.connect.assert_called_once_with()
        self.mock_transport.get_remote_server_key.assert_not_called()

    def _set_up_real_transport(
        self, *, presented_host_key: paramiko.PKey
    ) -> list[KexRecordingTransport]:
        """Replaces the mocked Transport with a real paramiko Transport whose key
        exchange is stubbed to present |presented_host_key|. Returns the list that
        each Transport the hook builds is appended to.
        """
        local_socket, remote_socket = socket.socketpair()
        self.addCleanup(local_socket.close)
        self.addCleanup(remote_socket.close)
        transports: list[KexRecordingTransport] = []

        def build_transport(
            _address: tuple[str, int], **kwargs: Any
        ) -> KexRecordingTransport:
            transport = KexRecordingTransport(local_socket, **kwargs)
            transports.append(transport)
            return transport

        self.mock_transport_cls.side_effect = build_transport
        return_values_by_attribute: dict[str, Any] = {
            "start_client": None,
            "get_remote_server_key": presented_host_key,
            "auth_publickey": [],
        }
        for attribute, return_value in return_values_by_attribute.items():
            patcher = patch.object(
                paramiko.Transport, attribute, return_value=return_value
            )
            patcher.start()
            self.addCleanup(patcher.stop)
        return transports

    def test_get_conn_matching_host_key_connects_without_warning(self) -> None:
        transports = self._set_up_real_transport(
            presented_host_key=self.server_host_key
        )
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        with self.assertNoLogs(level=logging.WARNING):
            client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.assertEqual(
            ("rsa-sha2-512", "rsa-sha2-256", "ssh-rsa"),
            transports[0].get_security_options().key_types[:3],
        )

    def test_get_conn_mismatched_host_key_warns_and_connects(self) -> None:
        self._set_up_real_transport(presented_host_key=self.other_host_key)
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        with self.assertLogs(level=logging.WARNING) as logs:
            client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.assertEqual(1, len(logs.output))
        self.assertIn("SFTP host key mismatch for connection", logs.output[0])
        self.assertIn(_CONN_ID, logs.output[0])
        self.assertIn(
            f"[ssh-rsa {_openssh_sha256_fingerprint(self.server_host_key)}]",
            logs.output[0],
        )
        self.assertIn(
            f"[ssh-rsa {_openssh_sha256_fingerprint(self.other_host_key)}]",
            logs.output[0],
        )

    def test_get_conn_mismatched_host_key_type_warns_and_connects(self) -> None:
        configured_host_key = _generate_ed25519_host_key()
        transports = self._set_up_real_transport(
            presented_host_key=self.server_host_key
        )
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(configured_host_key),
            }
        )

        with self.assertLogs(level=logging.WARNING) as logs:
            client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)
        self.assertIn("SFTP host key mismatch for connection", logs.output[0])
        self.assertIn(
            f"[ssh-ed25519 {_openssh_sha256_fingerprint(configured_host_key)}]",
            logs.output[0],
        )
        self.assertIn(
            f"[ssh-rsa {_openssh_sha256_fingerprint(self.server_host_key)}]",
            logs.output[0],
        )
        key_types = transports[0].get_security_options().key_types
        self.assertEqual("ssh-ed25519", key_types[0])
        self.assertIn("rsa-sha2-256", key_types)

    def test_get_conn_enforced_without_host_key_raises_before_connecting(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING

        with self.assertRaisesRegex(
            ConnectionError, "No host_key configured for connection"
        ):
            self._build_hook().get_conn()

        self.mock_transport_cls.assert_not_called()

    def test_get_conn_enforced_matching_host_key_connects(self) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING
        self._set_up_real_transport(presented_host_key=self.server_host_key)
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        with self.assertNoLogs(level=logging.WARNING):
            client = self._build_hook().get_conn()

        self.assertIs(self.mock_client, client)

    def test_get_conn_enforced_mismatched_host_key_raises_before_auth(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING
        self._set_up_real_transport(presented_host_key=self.other_host_key)
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        with patch.object(
            paramiko.Transport, "auth_password"
        ) as mock_auth_password, patch.object(
            paramiko.Transport, "close"
        ) as mock_close, self.assertRaises(
            ConnectionError
        ) as context:
            self._build_hook().get_conn()

        cause = context.exception.__cause__
        self.assertIsInstance(cause, ConnectionError)
        self.assertIn("SFTP host key mismatch for connection", str(cause))
        self.assertIn(
            f"[ssh-rsa {_openssh_sha256_fingerprint(self.other_host_key)}]",
            str(cause),
        )
        paramiko.Transport.auth_publickey.assert_not_called()  # type: ignore[attr-defined]
        mock_auth_password.assert_not_called()
        self.mock_from_transport.assert_not_called()
        mock_close.assert_called_once_with()

    def test_get_conn_enforced_in_production(self) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_PRODUCTION

        with self.assertRaisesRegex(
            ConnectionError, "No host_key configured for connection"
        ):
            self._build_hook().get_conn()

        self.mock_transport_cls.assert_not_called()

    def _make_paramiko_support_ml_kem(self) -> None:
        """Makes every paramiko Transport built during the test list
        mlkem768x25519-sha256 as a supported key exchange, first in its default
        order. The installed paramiko 3.5.1 does not support ML-KEM, so without this
        no test can see how the hook orders or removes it.
        """
        kex_info_patcher = patch.dict(
            paramiko.Transport._kex_info,  # type: ignore[attr-defined]
            {"mlkem768x25519-sha256": MagicMock()},
        )
        kex_info_patcher.start()
        self.addCleanup(kex_info_patcher.stop)
        preferred_kex_patcher = patch.object(
            paramiko.Transport,
            "_preferred_kex",
            (
                "mlkem768x25519-sha256",
                *paramiko.Transport._preferred_kex,  # type: ignore[attr-defined]
            ),
        )
        preferred_kex_patcher.start()
        self.addCleanup(preferred_kex_patcher.stop)

    def _connect_with_real_transport(
        self,
        *,
        transport_kwargs: dict[str, Any],
        state_code: StateCode = StateCode.US_XX,
    ) -> paramiko.Transport:
        """Returns the real paramiko Transport that the hook built to connect to a
        server whose host key matches the configured one.
        """
        transports = self._set_up_real_transport(
            presented_host_key=self.server_host_key
        )
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        RecidivizSFTPHook(
            ssh_conn_id=_CONN_ID,
            state_code=state_code,
            transport_kwargs=transport_kwargs,
        ).get_conn()

        self.assertEqual(1, len(transports))
        return transports[0]

    def test_get_conn_offers_only_cnsa_1_0_algorithms_in_staging(self) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING

        transport = self._connect_with_real_transport(
            transport_kwargs=_TRANSPORT_KWARGS
        )

        # The profile lists mlkem768x25519-sha256 first, but the installed paramiko
        # does not support it.
        self.assertEqual(
            ("ecdh-sha2-nistp384", "diffie-hellman-group16-sha512"),
            transport.preferred_kex,
        )
        self.assertEqual(
            ("aes256-ctr", "aes256-gcm@openssh.com"), transport.preferred_ciphers
        )
        self.assertEqual(
            ("hmac-sha2-512", "hmac-sha2-512-etm@openssh.com"),
            transport.preferred_macs[:2],
        )
        self.assertIn("hmac-sha2-256", transport.preferred_macs)
        self.assertIn("hmac-sha1", transport.preferred_macs)

    def test_get_conn_offers_only_cnsa_1_0_algorithms_in_production(self) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_PRODUCTION

        transport = self._connect_with_real_transport(
            transport_kwargs=_TRANSPORT_KWARGS
        )

        self.assertEqual(
            ("ecdh-sha2-nistp384", "diffie-hellman-group16-sha512"),
            transport.preferred_kex,
        )
        self.assertEqual(
            ("aes256-ctr", "aes256-gcm@openssh.com"), transport.preferred_ciphers
        )

    def test_get_conn_in_staging_offers_ml_kem_first_when_paramiko_supports_it(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING
        self._make_paramiko_support_ml_kem()

        transport = self._connect_with_real_transport(
            transport_kwargs=_TRANSPORT_KWARGS
        )

        self.assertEqual(
            (
                "mlkem768x25519-sha256",
                "ecdh-sha2-nistp384",
                "diffie-hellman-group16-sha512",
            ),
            transport.preferred_kex,
        )

    def test_get_conn_offers_default_algorithms_in_other_projects(self) -> None:
        transport = self._connect_with_real_transport(
            transport_kwargs=_TRANSPORT_KWARGS
        )

        self.assertEqual("curve25519-sha256@libssh.org", transport.preferred_kex[0])
        self.assertEqual("aes128-ctr", transport.preferred_ciphers[0])
        self.assertEqual("hmac-sha2-256", transport.preferred_macs[0])

    def test_get_conn_in_staging_keeps_key_exchange_a_connection_already_limits(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING

        with self.assertLogs(level=logging.WARNING) as logs:
            transport = self._connect_with_real_transport(
                transport_kwargs={
                    "disabled_algorithms": {
                        "kex": [
                            "curve25519-sha256@libssh.org",
                            "ecdh-sha2-nistp256",
                            "ecdh-sha2-nistp384",
                            "ecdh-sha2-nistp521",
                            "diffie-hellman-group16-sha512",
                        ]
                    }
                }
            )

        self.assertEqual(
            (
                "diffie-hellman-group-exchange-sha256",
                "diffie-hellman-group14-sha256",
            ),
            transport.preferred_kex,
        )
        self.assertEqual(
            ("aes256-ctr", "aes256-gcm@openssh.com"), transport.preferred_ciphers
        )
        self.assertEqual(1, len(logs.output))
        self.assertIn(
            f"Connection [{_CONN_ID}] disables its own key exchange algorithms",
            logs.output[0],
        )

    def test_default_profile_offers_ml_kem_first(self) -> None:
        self.assertEqual(
            SftpSshProfile(
                kex_algorithms=(
                    "mlkem768x25519-sha256",
                    "ecdh-sha2-nistp384",
                    "diffie-hellman-group16-sha512",
                ),
                offers_post_quantum_kex=True,
            ),
            DEFAULT_SFTP_SSH_PROFILE,
        )

    def test_get_sftp_ssh_profile_without_override_returns_default(self) -> None:
        self.assertEqual(
            DEFAULT_SFTP_SSH_PROFILE, get_sftp_ssh_profile(StateCode.US_XX)
        )

    def test_get_sftp_ssh_profile_override_does_not_affect_other_states(
        self,
    ) -> None:
        with patch.dict(STATE_SFTP_SSH_PROFILES, {StateCode.US_YY: _US_YY_PROFILE}):
            self.assertEqual(_US_YY_PROFILE, get_sftp_ssh_profile(StateCode.US_YY))
            self.assertEqual(
                DEFAULT_SFTP_SSH_PROFILE, get_sftp_ssh_profile(StateCode.US_XX)
            )

    def test_all_profiles_list_known_key_exchange_algorithms(self) -> None:
        # The installed paramiko does not support mlkem768x25519-sha256, so it is
        # added to what paramiko knows.
        known_kex_algorithms = {
            "mlkem768x25519-sha256",
            *paramiko.Transport._kex_info,  # type: ignore[attr-defined]
        }
        for state_code, profile in [
            (None, DEFAULT_SFTP_SSH_PROFILE),
            *STATE_SFTP_SSH_PROFILES.items(),
        ]:
            with self.subTest(state_code=state_code):
                for kex in profile.kex_algorithms:
                    self.assertIn(kex, known_kex_algorithms)

    def test_get_conn_in_staging_offers_overridden_state_its_own_profile(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING

        with patch.dict(STATE_SFTP_SSH_PROFILES, {StateCode.US_YY: _US_YY_PROFILE}):
            overridden_transport = self._connect_with_real_transport(
                transport_kwargs=_TRANSPORT_KWARGS, state_code=StateCode.US_YY
            )
            default_transport = self._connect_with_real_transport(
                transport_kwargs=_TRANSPORT_KWARGS, state_code=StateCode.US_XX
            )

        self.assertEqual(("ecdh-sha2-nistp384",), overridden_transport.preferred_kex)
        self.assertEqual(
            ("ecdh-sha2-nistp384", "diffie-hellman-group16-sha512"),
            default_transport.preferred_kex,
        )

    def test_get_conn_without_post_quantum_drops_ml_kem_in_other_projects(
        self,
    ) -> None:
        self._make_paramiko_support_ml_kem()

        with patch.dict(STATE_SFTP_SSH_PROFILES, {StateCode.US_YY: _US_YY_PROFILE}):
            transport = self._connect_with_real_transport(
                transport_kwargs=_TRANSPORT_KWARGS, state_code=StateCode.US_YY
            )

        self.assertNotIn("mlkem768x25519-sha256", transport.preferred_kex)
        self.assertEqual("curve25519-sha256@libssh.org", transport.preferred_kex[0])

    def test_get_conn_without_post_quantum_drops_ml_kem_when_connection_limits_kex(
        self,
    ) -> None:
        self.mock_get_project_id.return_value = GCP_PROJECT_STAGING
        self._make_paramiko_support_ml_kem()

        with patch.dict(
            STATE_SFTP_SSH_PROFILES, {StateCode.US_YY: _US_YY_PROFILE}
        ), self.assertLogs(level=logging.WARNING):
            transport = self._connect_with_real_transport(
                transport_kwargs={
                    "disabled_algorithms": {
                        "kex": [
                            "curve25519-sha256@libssh.org",
                            "ecdh-sha2-nistp256",
                            "ecdh-sha2-nistp384",
                            "ecdh-sha2-nistp521",
                            "diffie-hellman-group16-sha512",
                        ]
                    }
                },
                state_code=StateCode.US_YY,
            )

        self.assertEqual(
            (
                "diffie-hellman-group-exchange-sha256",
                "diffie-hellman-group14-sha256",
            ),
            transport.preferred_kex,
        )

    def _diagnostics_from_logs(self, log_lines: list[str]) -> dict[str, Any]:
        """Returns the parsed JSON object from the single diagnostics line in
        |log_lines|.
        """
        diagnostics_lines = [
            line for line in log_lines if SFTP_CONNECTION_DIAGNOSTICS_LOG_PREFIX in line
        ]
        self.assertEqual(1, len(diagnostics_lines))
        return json.loads(
            diagnostics_lines[0].split(SFTP_CONNECTION_DIAGNOSTICS_LOG_PREFIX, 1)[1]
        )

    def test_get_conn_logs_connection_diagnostics(self) -> None:
        self.mock_transport.auth_publickey.return_value = ["password"]

        with self.assertLogs(level=logging.INFO) as logs:
            self._build_hook().get_conn()

        self.assertEqual(
            {
                "connection_id": "us_xx_sftp_conn_id",
                "state_code": "US_XX",
                "server_banner": "SSH-2.0-OpenSSH_9.6",
                "server_kex_algorithms": [
                    "mlkem768x25519-sha256",
                    "ecdh-sha2-nistp384",
                    "kex-strict-s-v00@openssh.com",
                ],
                "server_host_key_algorithms": ["rsa-sha2-512", "ssh-ed25519"],
                "server_ciphers": ["aes256-ctr", "aes128-ctr"],
                "server_macs": ["hmac-sha2-512", "hmac-sha2-256"],
                "server_sig_algs": ["ssh-ed25519", "rsa-sha2-256", "rsa-sha2-512"],
                "negotiated_kex": "mlkem768x25519-sha256",
                "negotiated_host_key_type": "rsa-sha2-512",
                "negotiated_cipher": "aes256-ctr",
                "negotiated_mac": "hmac-sha2-512",
                "login_signature_algorithm": "rsa-sha2-512",
                "gex_modulus_bits": None,
            },
            self._diagnostics_from_logs(logs.output),
        )

    def test_get_conn_connection_diagnostics_hold_no_credentials(self) -> None:
        self.mock_transport.auth_publickey.return_value = ["password"]

        with self.assertLogs(level=logging.INFO) as logs:
            self._build_hook().get_conn()

        diagnostics_line = next(
            line
            for line in logs.output
            if SFTP_CONNECTION_DIAGNOSTICS_LOG_PREFIX in line
        )
        for secret in [
            _LOGIN,
            _PASSWORD,
            _HOST,
            self.private_key.get_base64(),
            _serialize_private_key(self.private_key),
        ]:
            self.assertNotIn(secret, diagnostics_line)

    def test_get_conn_logs_connection_diagnostics_when_auth_fails(self) -> None:
        self.mock_transport.auth_publickey.side_effect = (
            paramiko.AuthenticationException("denied")
        )

        with self.assertLogs(level=logging.INFO) as logs, self.assertRaises(
            ConnectionError
        ):
            self._build_hook().get_conn()

        self.assertEqual(
            "mlkem768x25519-sha256",
            self._diagnostics_from_logs(logs.output)["negotiated_kex"],
        )

    def test_get_conn_connection_diagnostics_before_key_exchange_are_null(
        self,
    ) -> None:
        self._set_up_real_transport(presented_host_key=self.server_host_key)
        self.connection = self._build_connection(
            extra={
                "private_key": _serialize_private_key(self.private_key),
                "host_key": _host_key_extra(self.server_host_key),
            }
        )

        with self.assertLogs(level=logging.INFO) as logs:
            self._build_hook().get_conn()

        self.assertEqual(
            {
                "connection_id": "us_xx_sftp_conn_id",
                "state_code": "US_XX",
                "server_banner": "",
                "server_kex_algorithms": None,
                "server_host_key_algorithms": None,
                "server_ciphers": None,
                "server_macs": None,
                "server_sig_algs": None,
                "negotiated_kex": None,
                "negotiated_host_key_type": None,
                "negotiated_cipher": "",
                "negotiated_mac": None,
                "login_signature_algorithm": None,
                "gex_modulus_bits": None,
            },
            self._diagnostics_from_logs(logs.output),
        )


class KexRecordingTransportTest(unittest.TestCase):
    """Tests for KexRecordingTransport"""

    @staticmethod
    def _server_kex_init() -> bytes:
        message = paramiko.Message()
        message.add_byte(paramiko.common.cMSG_KEXINIT)
        message.add_bytes(bytes(16))
        message.add_list(
            [
                "diffie-hellman-group-exchange-sha256",
                "diffie-hellman-group14-sha256",
            ]
        )
        message.add_list(["rsa-sha2-256", "ssh-rsa"])
        message.add_list(["aes256-ctr", "aes128-cbc"])
        message.add_list(["aes256-ctr", "aes128-cbc"])
        message.add_list(["hmac-sha2-256", "hmac-sha1"])
        message.add_list(["hmac-sha2-256", "hmac-sha1"])
        message.add_list(["none"])
        message.add_list(["none"])
        message.add_list([])
        message.add_list([])
        message.add_boolean(False)
        message.add_int(0)
        return message.asbytes()

    def test_parse_newkeys_records_server_offer_and_group_exchange_modulus(
        self,
    ) -> None:
        local_socket, remote_socket = socket.socketpair()
        self.addCleanup(local_socket.close)
        self.addCleanup(remote_socket.close)
        transport = KexRecordingTransport(local_socket)
        transport.remote_kex_init = (  # type: ignore[attr-defined]
            self._server_kex_init()
        )
        kex_engine = KexGexSHA256(transport)
        kex_engine.p = 2**2047 + 1
        transport.kex_engine = kex_engine

        with patch.object(paramiko.Transport, "_parse_newkeys") as mock_parse_newkeys:
            transport._parse_newkeys(paramiko.Message())

        mock_parse_newkeys.assert_called_once()
        self.assertEqual(
            [
                "diffie-hellman-group-exchange-sha256",
                "diffie-hellman-group14-sha256",
            ],
            transport.server_kex_algorithms,
        )
        self.assertEqual(
            ["rsa-sha2-256", "ssh-rsa"], transport.server_host_key_algorithms
        )
        self.assertEqual(["aes256-ctr", "aes128-cbc"], transport.server_ciphers)
        self.assertEqual(["hmac-sha2-256", "hmac-sha1"], transport.server_macs)
        self.assertEqual(
            "diffie-hellman-group-exchange-sha256", transport.negotiated_kex
        )
        self.assertEqual(2048, transport.gex_modulus_bits)
