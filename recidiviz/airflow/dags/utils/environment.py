# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2023 Recidiviz, Inc.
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
"""Helpers for environment detection"""
import os
from typing import Optional

# Environment variable that returns the name of the compsoer environment
# https://cloud.google.com/composer/docs/how-to/managing/environment-variables
COMPOSER_ENVIRONMENT = "COMPOSER_ENVIRONMENT"
# Cloud Composer sets this on every Airflow component to the image version
# without the Airflow suffix, "2.17.15" or "3.1.4".
COMPOSER_VERSION = "COMPOSER_VERSION"
RECIDIVIZ_APP_ENGINE_IMAGE = "RECIDIVIZ_APP_ENGINE_IMAGE"
DATA_PLATFORM_VERSION = "DATA_PLATFORM_VERSION"


def get_composer_environment() -> Optional[str]:
    return os.getenv(COMPOSER_ENVIRONMENT)


def get_composer_major_version() -> Optional[int]:
    """Returns the Cloud Composer major version this code runs under, or None
    outside Composer (tests, local DAG parsing) or when the value is not numeric.
    """
    version = os.getenv(COMPOSER_VERSION)
    if not version:
        return None
    major = version.split(".", maxsplit=1)[0]
    return int(major) if major.isdigit() else None


def is_composer_3() -> bool:
    """Returns whether this code runs on Cloud Composer 3. Its cluster lives in
    Google's tenant project and refuses cluster-scoped objects and a second
    sidecar container on user pods.
    """
    return get_composer_major_version() == 3


def is_experiment_environment() -> bool:
    composer_environment = get_composer_environment()
    return composer_environment is not None and "experiment" in composer_environment


def get_project_id() -> str:
    """
    Returns the project ID for the current environment.
    """
    if not (project_id_opt := os.environ.get("GCP_PROJECT")):
        raise ValueError("environment variable GCP_PROJECT not set.")

    return project_id_opt
