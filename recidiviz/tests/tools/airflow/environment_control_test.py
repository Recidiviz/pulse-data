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
"""Tests for the experiment environment config in environment_control."""
import os
import re
import unittest
from unittest.mock import patch

from google.cloud.orchestration.airflow.service_v1beta1 import types

from recidiviz.tools import deploy
from recidiviz.tools.airflow import environment_control
from recidiviz.tools.airflow.environment_control import (
    COMPOSER_3_IMAGE_VERSION,
    experiment_environment_config,
)
from recidiviz.utils.types import assert_type

_CLOUD_COMPOSER_TF_PATH = os.path.join(
    os.path.dirname(deploy.__file__), "terraform", "cloud-composer.tf"
)

# Captures the image_version of the orchestration-v3 environment.
_ORCHESTRATION_V3_IMAGE_VERSION_REGEX = re.compile(
    r'resource "google_composer_environment" "default_v3" \{'
    r'.*?image_version\s*=\s*"(?P<image_version>[^"]+)"',
    re.S,
)

_COMPOSER_2_IMAGE = "composer-2.17.15-airflow-2.11.1"
_KEY = "projects/cmek-test/locations/us-central1/keyRings/composer-cmek/cryptoKeys/recidiviz-staging-composer"


class TestExperimentEnvironmentConfig(unittest.TestCase):
    """Tests experiment_environment_config on Composer 2 and Composer 3."""

    def setUp(self) -> None:
        self.orchestration = types.Environment(
            name="projects/recidiviz-staging/locations/us-central1/environments/orchestration-v2",
            config=types.EnvironmentConfig(
                software_config=types.SoftwareConfig(
                    image_version=_COMPOSER_2_IMAGE,
                    env_variables={
                        "RECIDIVIZ_ENV": "staging",
                        "SENDGRID_API_KEY": "not-a-real-key",
                    },
                    pypi_packages={"us": "==3.1.1"},
                ),
                encryption_config=types.EncryptionConfig(kms_key_name=_KEY),
            ),
        )
        patches = [
            patch.object(
                environment_control, "get_gcloud_auth_user", return_value="tester"
            ),
            patch.object(
                environment_control,
                "get_default_compute_engine_service_account_email",
                return_value="composer-worker-service-account",
            ),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_composer_2_keeps_image_and_private_cluster(self) -> None:
        config = experiment_environment_config(self.orchestration, composer_3=False)
        self.assertEqual(_COMPOSER_2_IMAGE, config.software_config.image_version)
        self.assertTrue(
            config.private_environment_config.private_cluster_config.enable_private_endpoint
        )
        self.assertFalse(config.workloads_config.dag_processor.count)
        self.assertEqual(0.5, config.workloads_config.triggerer.memory_gb)
        self.assertEqual(
            types.TaskLogsRetentionConfig.TaskLogsStorageMode.CLOUD_LOGGING_AND_CLOUD_STORAGE,
            config.data_retention_config.task_logs_retention_config.storage_mode,
        )

    def test_composer_3_image_dag_processor_and_no_private_cluster(self) -> None:
        config = experiment_environment_config(self.orchestration, composer_3=True)
        self.assertEqual(COMPOSER_3_IMAGE_VERSION, config.software_config.image_version)
        self.assertTrue(config.private_environment_config.enable_private_environment)
        self.assertFalse(
            config.private_environment_config.private_cluster_config.enable_private_endpoint
        )
        self.assertEqual(1, config.workloads_config.dag_processor.count)
        self.assertEqual(1, config.workloads_config.triggerer.memory_gb)
        self.assertFalse(
            config.data_retention_config.task_logs_retention_config.storage_mode
        )
        self.assertTrue(config.node_config.network.endswith("/networks/default"))

    def test_both_copy_the_key_and_drop_email(self) -> None:
        for composer_3 in (False, True):
            config = experiment_environment_config(
                self.orchestration, composer_3=composer_3
            )
            self.assertEqual(_KEY, config.encryption_config.kms_key_name)
            self.assertNotIn("SENDGRID_API_KEY", config.software_config.env_variables)
            self.assertEqual(
                "us-docker.pkg.dev/recidiviz-staging/appengine/composer-gke-test-tester:latest",
                config.software_config.env_variables["RECIDIVIZ_APP_ENGINE_IMAGE"],
            )
            self.assertEqual({}, dict(config.software_config.pypi_packages))


class TestComposer3ImageVersion(unittest.TestCase):
    """Tests that Composer 3 experiment environments run the image
    orchestration-v3 runs."""

    def test_matches_orchestration_v3_image_version_in_terraform(self) -> None:
        with open(_CLOUD_COMPOSER_TF_PATH, encoding="utf-8") as f:
            match = _ORCHESTRATION_V3_IMAGE_VERSION_REGEX.search(f.read())

        self.assertEqual(
            COMPOSER_3_IMAGE_VERSION,
            assert_type(match, re.Match).group("image_version"),
            "Set COMPOSER_3_IMAGE_VERSION in environment_control.py to the "
            "image_version of google_composer_environment.default_v3 in "
            "cloud-composer.tf.",
        )
