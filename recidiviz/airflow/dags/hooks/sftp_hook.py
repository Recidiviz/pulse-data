# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2022 Recidiviz, Inc.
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
"""A custom SFTPHook that supports two-factor authenticated SFTP servers."""
import io
import logging
from contextlib import contextmanager
from typing import Any, Dict, Iterator, Optional

import paramiko
from airflow.providers.sftp.hooks.sftp import SFTPHook
from paramiko.transport import Transport

from recidiviz.airflow.dags.utils.environment import get_project_id
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING
from recidiviz.utils.types import assert_type

# Projects where a missing or mismatched SFTP host key blocks the connection instead
# of only logging a warning.
HOST_KEY_ENFORCED_PROJECTS = {GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION}

# Projects where SFTP connections only offer the classical algorithms in the NSA's
# CNSA 1.0 suite, which the NSA's December 2026 advisory names as the interim choice
# for servers that have no post-quantum key exchange.
CNSA_1_0_PROJECTS = {GCP_PROJECT_STAGING, GCP_PROJECT_PRODUCTION}

# CNSA 1.0 allows ECDH on P-384 and Diffie-Hellman with a modulus of at least 3072
# bits; group 16 is 4096 bits.
CNSA_1_0_KEX_ALGORITHMS = {"ecdh-sha2-nistp384", "diffie-hellman-group16-sha512"}

# CNSA 1.0 allows AES with 256-bit keys. The CBC modes are left out because SSH's
# use of CBC has known plaintext-recovery weaknesses.
CNSA_1_0_CIPHERS = {"aes256-ctr", "aes256-gcm@openssh.com"}

# Timeout set on the SFTPClient's socket (paramiko.Channel class). This timeout is used
# each time the underlying socket is reading or writing a single packet (which is, at most,
# 2^15 bytes, or 0.03 mb), not for the entire file. This is set as a backstop against
# flaky and/or silently dropped SFTP reads that can hang indefinitely.
SFTP_SOCKET_PACKET_READ_TIMEOUT = 180.0  # 3 minutes, in seconds


def _host_key_algorithms(host_key: paramiko.PKey) -> list[str]:
    """Returns the host key algorithms that negotiate |host_key|'s type, matching
    the ones paramiko's Transport.connect(hostkey=...) would allow.
    """
    if isinstance(host_key, paramiko.RSAKey):
        return ["rsa-sha2-512", "rsa-sha2-256", "ssh-rsa"]
    return [host_key.get_name()]


class RecidivizSFTPHook(SFTPHook):
    """Custom SFTPHook that supports two-factor authenticated SFTP servers."""

    def __init__(
        self,
        *,
        ssh_conn_id: str,
        transport_kwargs: Dict[str, Any],
        **kwargs: Any,
    ) -> None:
        super().__init__(ssh_conn_id=ssh_conn_id, **kwargs)
        self.conn: Optional[paramiko.SFTPClient] = None
        self._transport_kwargs = transport_kwargs

        # Enable debug logging when creating SFTP connections
        logging.basicConfig(level=logging.DEBUG)
        paramiko_loggers = [
            logging.getLogger("paramiko"),
            logging.getLogger("paramiko.sftp"),
            logging.getLogger("paramiko.transport"),
        ]

        for logger in paramiko_loggers:
            logger.setLevel(logging.DEBUG)

    @contextmanager
    def get_managed_conn(self) -> Iterator[paramiko.SFTPClient]:
        """The base class's managed connection builds its own SSH client, bypassing
        our get_conn() override. Route it through get_conn() so that the base class's
        helper methods (e.g. list_directory) use our two-factor authenticated, host key
        audited connection.
        """
        yield self.get_conn()

    def get_conn(self) -> paramiko.SFTPClient:  # type: ignore[override]
        """Retrieves the SFTP connection. This is overridden from the base class in order
        to support private key and password two-factor authentication. The server's host
        key is compared against the connection's `host_key` extra, which the base
        SSHHook parses into self.host_key. In the projects listed in
        HOST_KEY_ENFORCED_PROJECTS, a missing or mismatched key raises before any
        credentials are sent; elsewhere it is logged and the connection proceeds.
        """
        if self.conn is None:
            host_key_enforced = get_project_id() in HOST_KEY_ENFORCED_PROJECTS
            if host_key_enforced and self.host_key is None:
                raise ConnectionError(
                    f"No host_key configured for connection [{self.ssh_conn_id}]. "
                    "Host keys are enforced in this project, so the SFTP server "
                    "cannot be verified and no connection was attempted."
                )

            connection = self.get_connection(assert_type(self.ssh_conn_id, str))
            raw_private_key = connection.extra_dejson.get("private_key", None)
            private_key = (
                None
                if not raw_private_key
                else paramiko.RSAKey.from_private_key(io.StringIO(raw_private_key))
            )

            transport = Transport(
                (connection.host, connection.port or 22), **self._transport_kwargs
            )

            if get_project_id() in CNSA_1_0_PROJECTS:
                self._apply_cnsa_1_0_profile(transport)

            if self.host_key is None:
                logging.warning(
                    "No host_key configured for connection [%s]; the SFTP server's "
                    "host key will not be verified.",
                    self.ssh_conn_id,
                )
            else:
                security_options = transport.get_security_options()
                configured_key_types = _host_key_algorithms(self.host_key)
                security_options.key_types = configured_key_types + [
                    key_type
                    for key_type in security_options.key_types
                    if key_type not in configured_key_types
                ]

            try:
                transport.connect()
                if self.host_key is not None:
                    self._check_host_key(transport, host_key_enforced=host_key_enforced)
                if private_key:
                    logging.info("starting public key auth flow...")
                    next_steps = transport.auth_publickey(connection.login, private_key)
                    if next_steps:
                        if len(next_steps) == 1 and next_steps[0] == "password":
                            # Generally, if a private key authentication method is required, then
                            # a password has to be inputted as well as a second factor of auth.
                            # This allows paramiko to continue to create the connection by manually
                            # sending a message with password credentials forward.
                            message = paramiko.Message()
                            message.add_byte(paramiko.common.cMSG_USERAUTH_REQUEST)
                            message.add_string(connection.login)
                            message.add_string("ssh-connection")
                            message.add_string("password")
                            message.add_boolean(False)
                            message.add_string(connection.password)
                            # pylint: disable=protected-access
                            transport._send_message(message)  # type: ignore
                        else:
                            raise ValueError(
                                f"Unknown next authentication steps after public key auth: {next_steps}"
                            )
                else:
                    logging.info("starting password auth flow...")
                    transport.auth_password(connection.login, connection.password)
                client = paramiko.SFTPClient.from_transport(transport)
            except Exception as e:
                raise ConnectionError(
                    "Encountered an error while trying to establish an sftp connection. "
                    "If you are not sure the cause of this error, see go/sftp-debugging "
                    "for past errors and resolutions"
                ) from e
            if not client:
                raise ValueError("Expected proper SFTP client to be created.")
            client.sock.settimeout(SFTP_SOCKET_PACKET_READ_TIMEOUT)
            self.conn = client
        return self.conn

    def _apply_cnsa_1_0_profile(self, transport: paramiko.Transport) -> None:
        """Limits what |transport| offers the server to the CNSA 1.0 ciphers and key
        exchange algorithms, and moves the SHA-512 integrity checks to the front of
        its list. If the server supports none of the remaining ciphers or key
        exchange algorithms, the connection fails during negotiation, before any
        credentials are sent.

        The integrity checks are reordered rather than limited because some state
        servers only offer SHA-256 or SHA-1. The key exchange list is left alone
        for a connection whose transport kwargs already disable key exchange
        algorithms, because the two lists together could leave nothing to offer.
        """
        security_options = transport.get_security_options()
        security_options.ciphers = [
            cipher for cipher in security_options.ciphers if cipher in CNSA_1_0_CIPHERS
        ]
        digests = list(security_options.digests)
        security_options.digests = [
            digest for digest in digests if "sha2-512" in digest
        ] + [digest for digest in digests if "sha2-512" not in digest]

        if "kex" in self._transport_kwargs.get("disabled_algorithms", {}):
            logging.warning(
                "Connection [%s] disables its own key exchange algorithms, so its "
                "key exchange is not limited to the CNSA 1.0 algorithms.",
                self.ssh_conn_id,
            )
            return
        security_options.kex = [
            kex for kex in security_options.kex if kex in CNSA_1_0_KEX_ALGORITHMS
        ]

    def _check_host_key(
        self, transport: paramiko.Transport, *, host_key_enforced: bool
    ) -> None:
        """Compares the host key that |transport|'s server presented with the
        configured host_key. It runs after key exchange and before authentication,
        so on an enforced mismatch it closes |transport| and raises before the
        password or private key signature reaches the server.
        """
        server_key = transport.get_remote_server_key()
        configured_key = assert_type(self.host_key, paramiko.PKey)
        if (
            server_key.get_name() == configured_key.get_name()
            and server_key.asbytes() == configured_key.asbytes()
        ):
            logging.info(
                "SFTP host key for connection [%s] matches the configured host_key "
                "[%s %s].",
                self.ssh_conn_id,
                configured_key.get_name(),
                configured_key.fingerprint,
            )
            return
        mismatch = (
            f"SFTP host key mismatch for connection [{self.ssh_conn_id}]: configured "
            f"host_key is [{configured_key.get_name()} {configured_key.fingerprint}] "
            f"but the server presented [{server_key.get_name()} "
            f"{server_key.fingerprint}]."
        )
        if host_key_enforced:
            transport.close()
            raise ConnectionError(
                f"{mismatch} Host keys are enforced in this project, so the "
                "connection was closed before authentication. If the state "
                "rotated its host key, confirm the new fingerprint with the state "
                "out of band before updating the connection's host_key extra."
            )
        logging.warning(
            "%s Connecting anyway because host keys are not enforced in this project.",
            mismatch,
        )
