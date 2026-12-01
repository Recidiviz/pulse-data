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
"""REST transport for sending HTTP requests to external state systems."""
import abc
import base64
import logging
import threading
import time

import attr
import requests

from recidiviz.common.http import HttpMethod
from recidiviz.utils.secrets import get_secret
from recidiviz.utils.types import assert_type


class AuthStrategy(abc.ABC):
    """Produces auth headers from a credential string."""

    @abc.abstractmethod
    def headers(self, credential: str, base_url: str) -> dict[str, str]:
        """Returns the auth headers for a request to base_url made with credential."""

    def discard_cached_auth(  # pylint: disable=unused-argument
        self, credential: str, base_url: str
    ) -> bool:
        """Drops any auth cached for credential and base_url, and returns whether a
        retried request would get fresh auth. Strategies that cache nothing
        return False."""
        return False


class BasicAuth(AuthStrategy):
    """HTTP Basic auth: ``Authorization: Basic base64(credential)``."""

    def headers(self, credential: str, base_url: str) -> dict[str, str]:
        encoded = base64.b64encode(credential.encode()).decode()
        return {"Authorization": f"Basic {encoded}"}


class TokenHeaderAuth(AuthStrategy):
    """Custom header token auth, e.g. ``Recidiviz-Credential-Token: key``."""

    def __init__(self, header_name: str) -> None:
        self.header_name = header_name

    def headers(self, credential: str, base_url: str) -> dict[str, str]:
        return {self.header_name: credential}


@attr.define(frozen=True, kw_only=True)
class _CachedBearerToken:
    """A bearer token and the monotonic clock time after which it must not be used."""

    token: str
    """The token sent in the Authorization header."""

    use_until: float
    """time.monotonic() value after which a new token must be requested."""


class BearerTokenLoginAuth(AuthStrategy):
    """Bearer auth for APIs that issue a short-lived token from a login endpoint.

    The credential is a JSON object like {"username": "...", "password": "..."}.
    The login endpoint at base_url + login_path takes that object as its body and
    returns {"token": "...", "tokenType": "Bearer", "expiresIn": 1800}.

    Tokens are cached per process until shortly before they expire. Systems like
    TN TOMIS 2.0 cap how many live tokens one account may hold and revoke the
    oldest on each new login, so logging in for every request would keep revoking
    tokens that other instances are still using.
    """

    # Stop using a token this many seconds before it expires so a request sent
    # just before expiry doesn't arrive just after it.
    _EXPIRY_MARGIN_SECONDS = 60

    def __init__(self, *, login_path: str, timeout_seconds: int) -> None:
        """
        Args:
            login_path: Path of the login endpoint relative to the base URL, e.g.
                "/Authentication/token".
            timeout_seconds: Timeout for each login request.
        """
        self.login_path = login_path
        self.timeout_seconds = timeout_seconds
        self._lock = threading.Lock()
        self._cached_tokens: dict[tuple[str, str], _CachedBearerToken] = {}

    def headers(self, credential: str, base_url: str) -> dict[str, str]:
        with self._lock:
            cached = self._cached_tokens.get((credential, base_url))
            if cached is None or time.monotonic() >= cached.use_until:
                cached = self._log_in(credential, base_url)
                self._cached_tokens[(credential, base_url)] = cached
        return {"Authorization": f"Bearer {cached.token}"}

    def discard_cached_auth(self, credential: str, base_url: str) -> bool:
        with self._lock:
            self._cached_tokens.pop((credential, base_url), None)
        return True

    def _log_in(self, credential: str, base_url: str) -> _CachedBearerToken:
        """Returns a new token from the login endpoint. Raises on a non-200
        response, which TOMIS 2.0 sends for bad credentials (401), a locked
        account (423), and rate limiting (429)."""
        response = requests.post(
            url=f"{base_url}{self.login_path}",
            headers={"Content-Type": "application/json"},
            data=credential,
            timeout=self.timeout_seconds,
        )
        response.raise_for_status()
        body = response.json()
        if body["tokenType"] != "Bearer":
            raise ValueError(
                f"Expected a Bearer token from [{self.login_path}], got token type "
                f"[{body['tokenType']}]"
            )
        return _CachedBearerToken(
            token=assert_type(body["token"], str),
            use_until=time.monotonic()
            + assert_type(body["expiresIn"], int)
            - self._EXPIRY_MARGIN_SECONDS,
        )


@attr.s(frozen=True)
class RestTransportConfig:
    """Configuration for resolving secrets and making HTTP requests."""

    # Human-readable label for the external system, used only in log messages
    # and error strings (e.g. "TN TOMIS", "ND Elite").
    system_name: str = attr.ib()

    # Name of a secret in Google Secret Manager (in the current deployed
    # project) whose value is the credential string used for authentication.
    # How the credential is applied to requests is determined by
    # |auth_strategy|.
    credential_secret: str = attr.ib()

    # Name of a secret in Google Secret Manager (in the current deployed
    # project) whose value is the production URL to send requests to.
    url_secret: str = attr.ib()

    # Name of a secret in Google Secret Manager (in the current deployed
    # project) whose value is a test/staging URL. Used instead of |url_secret|
    # when RestTransport is constructed with ``use_test_url=True``, e.g. for
    # dry-run or staging writeback calls.
    test_url_secret: str = attr.ib()

    # Strategy that turns the resolved |credential_secret| value into HTTP
    # headers (e.g. Basic auth, custom token header).
    auth_strategy: AuthStrategy = attr.ib()

    # HTTP method used for requests. Defaults to PUT.
    http_method: HttpMethod = attr.ib(default=HttpMethod.PUT)

    # Timeout in seconds for each outbound request. Defaults to 360.
    timeout_seconds: int = attr.ib(default=360)

    # MIME type sent as the Content-Type request header. Defaults to
    # application/json; use text/xml for systems that require XML bodies.
    content_type: str = attr.ib(default="application/json")

    # Path appended to the URL from the URL secret, for systems whose URL secret
    # holds a base URL shared by several endpoints (e.g. a login endpoint used by
    # |auth_strategy|). Defaults to no path.
    request_path: str = attr.ib(default="")

    # Name of a secret holding the credential to use with |test_url_secret|, for
    # systems whose test environment takes different credentials. Defaults to
    # |credential_secret| for both URLs.
    test_credential_secret: str | None = attr.ib(default=None)

    # Non-200 status codes that send returns instead of raising, for systems that
    # report a rejection in a body the caller reads. Defaults to none.
    rejection_status_codes: frozenset[int] = attr.ib(factory=frozenset)


class RestTransport:
    """Resolves secrets and sends HTTP requests to an external system.

    Secrets are resolved once at construction. Call :meth:`send` one or more
    times to issue requests.
    """

    def __init__(self, config: RestTransportConfig, *, use_test_url: bool) -> None:
        self._config = config
        url_secret = config.test_url_secret if use_test_url else config.url_secret
        credential_secret = (
            config.test_credential_secret
            if use_test_url and config.test_credential_secret
            else config.credential_secret
        )
        base_url = get_secret(url_secret)
        credential = get_secret(credential_secret)

        if base_url is None or credential is None:
            logging.error("Unable to get secrets for %s", config.system_name)
            raise EnvironmentError(f"Unable to get secrets for {config.system_name}")

        self._base_url = base_url
        self._credential = credential

    @property
    def system_name(self) -> str:
        return self._config.system_name

    def _request(self, body: str) -> requests.Response:
        return requests.request(
            method=self._config.http_method.value,
            url=f"{self._base_url}{self._config.request_path}",
            headers={
                "Content-Type": self._config.content_type,
                **self._config.auth_strategy.headers(self._credential, self._base_url),
            },
            data=body,
            timeout=self._config.timeout_seconds,
        )

    def send(self, body: str, *, log_context: str | None = None) -> requests.Response:
        """Sends a request and returns the response. Raises on a connection error
        or a non-200 response not in |rejection_status_codes|. When the auth strategy caches auth that the system
        can revoke, a 401 drops the cached auth and retries once.

        Args:
            body: Request body, serialized as |content_type|.
            log_context: Optional extra context for log messages
                (e.g. ``"page 3"``).
        """
        context_suffix = f" for {log_context}" if log_context else ""
        start_time = time.perf_counter()

        try:
            response = self._request(body)
            if (
                response.status_code == requests.codes.unauthorized
                and self._config.auth_strategy.discard_cached_auth(
                    self._credential, self._base_url
                )
            ):
                response = self._request(body)
            if (
                response.status_code != requests.codes.ok
                and response.status_code not in self._config.rejection_status_codes
            ):
                response.raise_for_status()
        except requests.exceptions.HTTPError as e:
            # The failed response may be the auth strategy's login, not the request.
            failed_response = assert_type(e.response, requests.Response)
            duration = round(time.perf_counter() - start_time, 2)
            logging.error(
                "Request to %s%s failed with code %s in %s seconds: %s",
                self._config.system_name,
                context_suffix,
                failed_response.status_code,
                duration,
                failed_response.text,
            )
            raise
        except Exception as e:
            duration = round(time.perf_counter() - start_time, 2)
            logging.error(
                "Request to %s%s failed in %s seconds with error: %s",
                self._config.system_name,
                context_suffix,
                duration,
                e,
            )
            raise

        duration = round(time.perf_counter() - start_time, 2)
        logging.info(
            "Request to %s%s completed with status code %s in %s seconds",
            self._config.system_name,
            context_suffix,
            response.status_code,
            duration,
        )
        return response
