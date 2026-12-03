# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2021 Recidiviz, Inc.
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
"""
This module contains various pieces related to the Case Triage authentication / authorization flow
"""
import logging
import threading
import time
from functools import wraps
from http import HTTPStatus
from typing import Any, Callable, Dict, List, Optional, Union
from urllib.error import URLError
from urllib.request import urlopen

import jwt
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from flask import request
from flask.sessions import SessionMixin
from jwt.api_jwk import PyJWKSet
from jwt.exceptions import MissingRequiredClaimError

from recidiviz.utils.flask_exception import FlaskException

TokenClaims = Dict[str, Union[str, int]]

EMAIL_ADDRESS_CLAIM = "https://dashboard.recidiviz.org/email_address"

ROLES_CLAIMS = "https://dashboard.recidiviz.org/roles"
JUSTICE_COUNTS_ADMIN_CLAIM = "justice-counts-admin"

# A token signed with an unknown key ID makes Auth0Config fetch the tenant's JWKS
# again, at most once per this many seconds, so a stream of tokens with made-up key
# IDs can't turn each request into a call to Auth0.
JWKS_REFETCH_MIN_INTERVAL_SECONDS = 300


def get_jwt_claim(claim: str, claims: TokenClaims) -> Union[str, int]:
    if claim not in claims:
        raise jwt.MissingRequiredClaimError(claim)

    return claims[claim]


class AuthorizationError(FlaskException):
    """Exception for when the authorization flow fails."""

    def __init__(self, code: str, description: str) -> None:
        super().__init__(code, description, HTTPStatus.UNAUTHORIZED)


class Auth0Config:
    """Data object for wrapping/validating our Auth0 configuration JSON"""

    def __init__(self, config_json: Dict[str, Any], jwks: PyJWKSet) -> None:
        self.config_json = config_json

        # Algorithms to use when encoding / decoding JWTs
        self.algorithms: List[str] = self.config_json["algorithms"]

        # The "aud" (audience) claim identifies the recipients that the JWT is intended for.
        # If presented with a token that does not match this audience, we will raise an `AuthorizationError` exception
        self.audience: str = self.config_json["audience"]

        # The public identifier of the Application we are authenticating with.
        # This is used by the front-end for authenticating with the correct Auth0 application
        self.client_id: str = self.config_json["clientId"]

        # The domain of our Auth0 tenant
        # This is used by the front-end when redirecting to the hosted Auth0 authentication flow
        self.domain: str = self.config_json["domain"]

        # The "iss" (issuer) claim identifies the application that issued the token
        # If presented with a token that was not issued by this value, we will raise an `AuthorizationError` exception
        self.issuer: str = f"https://{self.domain}/"

        self.jwks: Dict[Optional[str], RSAPublicKey] = self._keys_by_id(jwks)

        self._jwks_refetch_lock = threading.Lock()
        self._last_jwks_refetch_monotonic: float | None = None

        # Validate `algorithms` input value
        if "RS256" not in self.algorithms or len(self.algorithms) > 1:
            raise ValueError(
                "Our Auth0 integration currently only supports the RS256 algorithm"
            )

    def get_key(self, key_id: str) -> Optional[RSAPublicKey]:
        """Returns the public key for key_id, or None if the tenant doesn't publish it.

        When key_id isn't among the cached keys, fetches the tenant's JWKS again
        before giving up, so tokens signed after an Auth0 signing-key rotation verify
        without a server restart. Fetches happen at most once every
        JWKS_REFETCH_MIN_INTERVAL_SECONDS.
        """
        if key_id in self.jwks:
            return self.jwks[key_id]

        with self._jwks_refetch_lock:
            if key_id not in self.jwks and self._can_refetch_jwks():
                self._last_jwks_refetch_monotonic = time.monotonic()
                try:
                    self.jwks = self._keys_by_id(self._fetch_jwks(self.domain))
                except URLError as e:
                    # Auth0 is unreachable. Keep the keys we have; the token is then
                    # rejected as having an unknown key.
                    logging.error("Failed to refetch Auth0 JWKS: %s", e)

        return self.jwks.get(key_id, None)

    def _can_refetch_jwks(self) -> bool:
        if self._last_jwks_refetch_monotonic is None:
            return True
        return (
            time.monotonic() - self._last_jwks_refetch_monotonic
            >= JWKS_REFETCH_MIN_INTERVAL_SECONDS
        )

    @staticmethod
    def _keys_by_id(jwks: PyJWKSet) -> Dict[Optional[str], RSAPublicKey]:
        return {jwk.key_id: jwk.key for jwk in jwks.keys}

    @staticmethod
    def _fetch_jwks(domain: str) -> PyJWKSet:
        with urlopen(f"https://{domain}/.well-known/jwks.json") as json_response:
            return PyJWKSet.from_json(json_response.read())

    def as_public_config(self) -> Dict[str, str]:
        # Returns a set of variables used for configuring the Auth0 frontend.
        # All data returned by this function is assumed to be publically accessible
        return {
            "audience": self.audience,
            "clientId": self.client_id,
            "domain": self.domain,
        }

    @staticmethod
    def from_config_json(config_json: Dict[str, Any]) -> "Auth0Config":
        return Auth0Config(config_json, Auth0Config._fetch_jwks(config_json["domain"]))


def get_token_auth_header(auth_header: Optional[str] = None) -> str:
    """Obtains the Access Token from the Authorization Header.

    Parameters:
        - auth: The authorization header of the request. If not provided, uses the
            header from Flask.request.
    """
    auth = (
        auth_header if auth_header is not None else request.headers.get("Authorization")
    )
    if not auth:
        raise AuthorizationError(
            code="authorization_header_missing",
            description="Authorization header is expected",
        )

    parts = auth.split()

    if parts[0].lower() != "bearer":
        raise AuthorizationError(
            code="invalid_header",
            description="Authorization header must start with Bearer",
        )
    if len(parts) == 1:
        raise AuthorizationError(
            code="invalid_header",
            description="Token not found",
        )
    if len(parts) > 2:
        raise AuthorizationError(
            code="invalid_header",
            description="Authorization header must be Bearer token",
        )

    token = parts[1]
    return token


def build_auth0_authorization_handler(
    authorization_config: Auth0Config,
    on_successful_authorization: Callable,
    auth_header: Optional[Any] = None,
) -> Callable:
    """Builds a callable which processes Auth0 authorization"""

    def authorization_handler() -> None:
        """
        Determines if the access token provided in the request `Authorization` header is valid
        If it is not valid, raise an exception
        If it is valid, call our `on_successful_authorization` callback before executing the decorated route
        """
        try:
            token = get_token_auth_header(auth_header=auth_header)
            unverified_header = jwt.get_unverified_header(token)
            rsa_key = authorization_config.get_key(unverified_header["kid"])

            if rsa_key:
                try:
                    payload = jwt.decode(
                        token,
                        # `jwt.decode` specifies this argument as a string, but `RSAAlgorithm.prepare_key` accepts an
                        # instance of `RSAPublicKey`
                        rsa_key,  # type: ignore
                        algorithms=authorization_config.algorithms,
                        issuer=authorization_config.issuer,
                        audience=authorization_config.audience,
                    )
                except jwt.ExpiredSignatureError as e:
                    raise AuthorizationError(
                        code="token_expired",
                        description="token is expired",
                    ) from e
                except (
                    jwt.InvalidIssuerError,
                    jwt.InvalidAudienceError,
                    jwt.MissingRequiredClaimError,
                ) as e:
                    raise AuthorizationError(
                        code="invalid_claims",
                        description="incorrect claims, please check the audience and issuer",
                    ) from e
                except Exception as e:
                    raise AuthorizationError(
                        code="invalid_header",
                        description="Unable to parse authentication token.",
                    ) from e

                on_successful_authorization(payload)
            else:
                raise AuthorizationError(
                    code="invalid_header",
                    description="Unable to find appropriate key",
                )
        except Exception as e:
            logging.error("Error in auth handler: %s", e)
            raise e

    return authorization_handler


def build_auth0_authorization_decorator(
    authorization_config: Auth0Config, on_successful_authorization: Callable
) -> Callable:
    """Decorator builder for Auth0 authorization"""

    handle_authorization = build_auth0_authorization_handler(
        authorization_config, on_successful_authorization
    )

    def decorated(route: Callable) -> Callable:
        @wraps(route)
        def inner(*args: List[Any], **kwargs: Dict[str, Any]) -> Any:
            handle_authorization()

            return route(*args, **kwargs)

        return inner

    return decorated


def get_userinfo(claims: TokenClaims) -> Dict[str, str]:
    """Retrieve the user's information from Auth0 access token"""
    email = str(get_jwt_claim(EMAIL_ADDRESS_CLAIM, claims))
    return {"email": email}


def get_userinfo_from_token(claims: TokenClaims) -> Dict[str, str]:
    try:
        return get_userinfo(claims)
    except MissingRequiredClaimError as e:
        raise AuthorizationError(
            code="invalid_claims", description="claims must include email address"
        ) from e


def get_permissions_from_token(claims: TokenClaims) -> Any:
    """See https://auth0.com/docs/get-started/apis/enable-role-based-access-control-for-apis
    If the RBAC is enabled and "Add Permissions in the Access Token toggle" is checked,
    all permissions assigned to the user will be included in the permissions claim of the access token.
    """
    return claims.get("permissions")


def passthrough_authorization_decorator() -> Callable:
    def decorated(route: Callable) -> Callable:
        @wraps(route)
        def inner(*args: List[Any], **kwargs: Dict[str, Any]) -> Any:
            return route(*args, **kwargs)

        return inner

    return decorated


def update_session_with_user_info(
    session: SessionMixin,
    jwt_claims: TokenClaims,
    auth_error: FlaskException,
    impersonated_key: Optional[str] = None,
) -> None:
    """
    Memoize the user's info (email_address, picture, etc) into our session
    """
    # Populate the session with user information; This could have changed since the last request
    if session.get("jwt_sub", None) != jwt_claims["sub"]:
        session["jwt_sub"] = jwt_claims["sub"]
        session["user_info"] = get_userinfo_from_token(jwt_claims)
        # Also pop the impersonated email key if it exists, since the request could've been an impersonation request prior.
        if impersonated_key and impersonated_key in session:
            session.pop(impersonated_key)
    if "email" not in session["user_info"]:
        # This happens when API routes are hit with well-formed but
        # invalid authorization tokens, or if a previous error in populating user_info
        # was stored on the session.

        # to recover from errors, try refreshing user info
        session["user_info"] = get_userinfo_from_token(jwt_claims)

    # if that didn't work, deny access
    if "email" not in session["user_info"]:
        raise auth_error
