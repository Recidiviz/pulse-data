# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2019 Recidiviz, Inc.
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

"""Secrets for use at runtime."""

import logging
import os
from pathlib import Path
from typing import Dict, Optional, Tuple

from google.cloud import exceptions
from google.cloud.secretmanager_v1 import SecretManagerServiceClient

from recidiviz.utils import environment, metadata
from recidiviz.utils.environment import in_ci, in_development, in_test

__sm = None


def _sm() -> SecretManagerServiceClient:
    global __sm
    if not __sm:
        __sm = SecretManagerServiceClient()
    return __sm


@environment.test_only
def clear_sm() -> None:
    global __sm
    __sm = None


CACHED_SECRETS: Dict[Tuple[str, str], str] = {}


def get_secret(secret_id: str, project_id: Optional[str] = None) -> Optional[str]:
    """Retrieve secret from local cache or the Secret Manager.

    A helper function for processes to retrieve secrets. First checks a local cache: if not found, this will pull from
    the secret from the Secret Manager API and populate the local cache.

    Returns None if the secret could not be found.
    """
    if in_development() or in_test() or in_ci():
        try:
            return get_secret_from_local_directory(secret_id=secret_id)
        except OSError:
            logging.error("Couldn't locate local secret %s", secret_id)
            return None

    project_id = metadata.project_id() if project_id is None else project_id

    secret_value = CACHED_SECRETS.get((secret_id, project_id))

    if secret_value:
        return secret_value

    secret_name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"

    try:
        response = _sm().access_secret_version(name=secret_name)
    except exceptions.NotFound:
        logging.warning("Couldn't locate secret: [%s].", secret_id)
        return None
    except Exception:
        logging.error(
            "Couldn't successfully connect to secret manager to retrieve secret: [%s].",
            secret_id,
            exc_info=True,
        )
        return None

    if not response or not response.payload or not response.payload.data:
        logging.error("Couldn't retrieve secret: [%s].", secret_id)
        return None

    secret_value = response.payload.data.decode("UTF-8")
    if secret_value is None:
        logging.error("Couldn't decode secret: [%s].", secret_id)
        return None
    CACHED_SECRETS[(secret_id, project_id)] = secret_value
    return secret_value


def get_required_secret(secret_id: str) -> str:
    """Returns the value of secret_id, raising a ValueError if get_secret finds no
    value or an empty one."""
    value = get_secret(secret_id)
    if not value:
        raise ValueError(
            f"Missing secret [{secret_id}]. Add it to Secret Manager in this project."
        )
    return value


def get_secret_from_local_directory(secret_id: str) -> str:
    local_path = os.path.join(os.path.dirname(__file__), "../local")
    secret = Path(os.path.join(local_path, "gsm", secret_id)).read_text("utf-8")
    return secret.strip()
