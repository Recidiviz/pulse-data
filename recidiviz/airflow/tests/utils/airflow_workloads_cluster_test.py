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
"""Tests for airflow_workloads_cluster."""
import os
import unittest
from unittest.mock import MagicMock, patch

from recidiviz.airflow.dags.operators.recidiviz_kubernetes_pod_operator import (
    KubernetesEntrypointResourceAllocator,
)
from recidiviz.airflow.dags.utils import airflow_workloads_cluster
from recidiviz.airflow.dags.utils.airflow_workloads_cluster import (
    get_airflow_workloads_kubernetes_hook,
    runs_on_airflow_workloads_cluster,
)

_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID = {
    "recidiviz-staging": frozenset({"RawDataChunkNormalizationEntrypoint"}),
    "recidiviz-123": frozenset(),
}


@patch.object(
    airflow_workloads_cluster,
    "_AIRFLOW_WORKLOADS_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID",
    _ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID,
)
class TestRunsOnAirflowWorkloadsCluster(unittest.TestCase):
    """Tests for runs_on_airflow_workloads_cluster."""

    def test_entrypoint_listed_for_the_project(self) -> None:
        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-staging"}):
            self.assertTrue(
                runs_on_airflow_workloads_cluster("RawDataChunkNormalizationEntrypoint")
            )

    def test_entrypoint_listed_only_for_another_project(self) -> None:
        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-123"}):
            self.assertFalse(
                runs_on_airflow_workloads_cluster("RawDataChunkNormalizationEntrypoint")
            )

    def test_entrypoint_not_listed_for_the_project(self) -> None:
        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-staging"}):
            self.assertFalse(
                runs_on_airflow_workloads_cluster("RawDataFileChunkingEntrypoint")
            )

    def test_project_without_an_airflow_workloads_cluster(self) -> None:
        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-testing"}):
            self.assertFalse(
                runs_on_airflow_workloads_cluster("RawDataChunkNormalizationEntrypoint")
            )


class TestGetAirflowWorkloadsKubernetesHook(unittest.TestCase):
    """Tests for get_airflow_workloads_kubernetes_hook."""

    @patch.object(airflow_workloads_cluster, "GKEKubernetesHook")
    @patch.object(airflow_workloads_cluster, "GKEHook")
    def test_connects_to_the_dns_endpoint_of_the_projects_cluster(
        self, mock_gke_hook_cls: MagicMock, mock_gke_kubernetes_hook_cls: MagicMock
    ) -> None:
        cluster = mock_gke_hook_cls.return_value.get_cluster.return_value
        cluster.control_plane_endpoints_config.dns_endpoint_config.endpoint = (
            "gke-abc123.us-central1.gke.goog"
        )
        cluster.master_auth.cluster_ca_certificate = "ca-certificate"

        with patch.dict(os.environ, {"GCP_PROJECT": "recidiviz-staging"}):
            hook = get_airflow_workloads_kubernetes_hook()

        self.assertIs(mock_gke_kubernetes_hook_cls.return_value, hook)
        mock_gke_hook_cls.assert_called_once_with(location="us-central1")
        mock_gke_hook_cls.return_value.get_cluster.assert_called_once_with(
            name="airflow-workloads", project_id="recidiviz-staging"
        )
        mock_gke_kubernetes_hook_cls.assert_called_once_with(
            cluster_url="https://gke-abc123.us-central1.gke.goog",
            ssl_ca_cert="ca-certificate",
            use_dns_endpoint=True,
        )


class TestAirflowWorkloadsEntrypointClassNames(unittest.TestCase):
    """Tests that the per-project entrypoint lists only name real entrypoints."""

    def test_listed_entrypoint_class_names_are_real_entrypoints(self) -> None:
        # The entrypoint registry itself cannot be imported into the Airflow
        # environment. recidiviz_kubernetes_resources.yaml has one entry per
        # registered entrypoint, which
        # test_recidiviz_kubernetes_resources_matches_entrypoints in
        # recidiviz/tests/entrypoints/entrypoints_test.py enforces.
        real_entrypoint_class_names = set(
            KubernetesEntrypointResourceAllocator().resources_config
        )
        # pylint: disable=protected-access
        for (
            project_id,
            class_names,
        ) in (
            airflow_workloads_cluster._AIRFLOW_WORKLOADS_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID.items()
        ):
            with self.subTest(project_id=project_id):
                self.assertLessEqual(class_names, real_entrypoint_class_names)
