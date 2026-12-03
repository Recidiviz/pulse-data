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
"""Reads assessments from the University of Cincinnati Corrections Institute (UCCI)
Risk Assessment API, where ADCRR records ORAS assessments."""
import datetime
import logging
from typing import Any

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from recidiviz.utils.secrets import get_secret
from recidiviz.utils.types import assert_type

# Bandit flags these constants as hardcoded secrets, but they are secret ids.
UCCI_CLIENT_ID_SECRET_ID = "us_az_ucci_client_id"  # nosec B105
UCCI_CLIENT_SECRET_SECRET_ID = "us_az_ucci_client_secret"  # nosec B105

UCCI_PRODUCTION_BASE_URL = "https://youthriskapi.cech.uc.edu"
# UCCI's id for the application ADCRR uses, which UCCI requires on every request.
UCCI_APPLICATION_ID = "5"


# /assessment/agency only returns assessments created inside a date interval, so the
# interval starts well before UCCI held any ADCRR assessments.
LISTING_START_DATE = datetime.date(2000, 1, 1)
LISTING_PAGE_SIZE = 100
REQUEST_TIMEOUT_SECONDS = 60
UCCI_API_MAX_ATTEMPTS = 4


def _is_transient_request_failure(e: BaseException) -> bool:
    """Returns whether e is a request failure that may succeed on retry: a dropped
    connection, a timeout, or a 429 or 5xx response. Other HTTP errors, such as a 401
    for bad credentials, fail the same way every time."""
    if isinstance(e, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(e, requests.HTTPError):
        status_code = assert_type(e.response, requests.Response).status_code
        return status_code == 429 or status_code >= 500
    return False


class UcciApiClient:
    """Reads assessments from the UCCI Risk Assessment API."""

    def __init__(self, *, base_url: str, client_id: str, client_secret: str) -> None:
        self._base_url = base_url
        self._session = requests.Session()
        self._session.headers.update(
            {
                "ims-application": UCCI_APPLICATION_ID,
                "client-id": client_id,
                "client-secret": client_secret,
                "Content-Type": "application/json",
            }
        )

    @classmethod
    def from_secrets(cls, *, project_id: str) -> "UcciApiClient":
        """Returns a client for UCCI's production API, using the credentials stored
        in project_id's Secret Manager."""
        return cls(
            base_url=UCCI_PRODUCTION_BASE_URL,
            client_id=cls._required_secret(
                secret_id=UCCI_CLIENT_ID_SECRET_ID, project_id=project_id
            ),
            client_secret=cls._required_secret(
                secret_id=UCCI_CLIENT_SECRET_SECRET_ID, project_id=project_id
            ),
        )

    @staticmethod
    def _required_secret(*, secret_id: str, project_id: str) -> str:
        secret = get_secret(secret_id=secret_id, project_id=project_id)
        if secret is None:
            raise ValueError(
                f"Found no secret [{secret_id}] in project [{project_id}]. Create it "
                f"in that project's Secret Manager."
            )
        return secret

    @retry(
        retry=retry_if_exception(_is_transient_request_failure),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        stop=stop_after_attempt(UCCI_API_MAX_ATTEMPTS),
        before_sleep=before_sleep_log(logging.getLogger(__name__), logging.WARNING),
        reraise=True,
    )
    def _get(self, path: str, params: dict[str, str | int] | None) -> Any:
        """Returns the data field of the response to a GET of path, retrying
        transient failures with exponential backoff."""
        response = self._session.get(
            f"{self._base_url}{path}", params=params, timeout=REQUEST_TIMEOUT_SECONDS
        )
        response.raise_for_status()
        return response.json()["data"]

    def list_assessment_ids(self, *, end_date: datetime.date) -> list[int]:
        """Returns the id of every assessment, in any instrument, created on or
        before end_date. UCCI leaves deleted assessments out of this listing."""
        assessment_ids: set[int] = set()
        page = 1
        while True:
            data = self._get(
                "/assessment/agency",
                {
                    "interval[startDate]": LISTING_START_DATE.isoformat(),
                    "interval[endDate]": end_date.isoformat(),
                    "limit": LISTING_PAGE_SIZE,
                    "page": page,
                },
            )
            assessment_ids.update(a["id"] for a in data["assessments"])
            if page >= data["max_pages"]:
                return sorted(assessment_ids)
            page += 1

    def get_assessment(self, assessment_id: int) -> dict[str, Any]:
        """Returns the full details of one assessment."""
        return self._get(f"/assessment/{assessment_id}", None)["assessment"]
