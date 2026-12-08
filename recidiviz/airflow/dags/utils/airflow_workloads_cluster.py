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
"""Where the airflow-workloads GKE cluster is, how Airflow connects to it, and
which entrypoints run their pods on it instead of in Cloud Composer's own
cluster.

The cluster, its namespace, and its service accounts are defined in the Atmos
components airflow-workloads-kubernetes-cluster and
airflow-workloads-kubernetes-resources under recidiviz/tools/deploy/atmos.
"""
from airflow.providers.google.cloud.hooks.kubernetes_engine import (
    GKEHook,
    GKEKubernetesHook,
)
from kubernetes.client import models as k8s

from recidiviz.airflow.dags.utils.environment import get_project_id
from recidiviz.utils.environment import GCP_PROJECT_PRODUCTION, GCP_PROJECT_STAGING

AIRFLOW_WORKLOADS_CLUSTER_NAME = "airflow-workloads"
AIRFLOW_WORKLOADS_CLUSTER_LOCATION = "us-central1"
AIRFLOW_WORKLOADS_NAMESPACE = "airflow-workloads"
AIRFLOW_WORKLOADS_SERVICE_ACCOUNT_NAME = "airflow-workloads"

# Label and taint key of the cluster's workloads node pool. Must match
# workloads_node_key in the airflow-workloads-kubernetes-cluster component.
AIRFLOW_WORKLOADS_NODE_KEY = "recidiviz.org/airflow-workloads"

AIRFLOW_WORKLOADS_TOLERATIONS = [
    k8s.V1Toleration(
        key=AIRFLOW_WORKLOADS_NODE_KEY,
        operator="Equal",
        value="true",
        effect="NoSchedule",
    )
]
AIRFLOW_WORKLOADS_NODE_SELECTOR = {AIRFLOW_WORKLOADS_NODE_KEY: "true"}

# Entrypoint class names whose pods run on the airflow-workloads cluster, per
# project. An entrypoint not listed for a project runs in the Composer
# environment's own cluster there. Add an entrypoint to a project only after
# both Atmos components have been applied in that project.
# TODO(AUR-376): Once every entrypoint is listed for both projects, delete this
# mapping and the Composer cluster path in RecidivizKubernetesPodOperator.
_AIRFLOW_WORKLOADS_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID: dict[str, frozenset[str]] = {
    # TODO(AUR-376): List IdentityServiceExportEntrypoint once the identity
    # service's CALLER_BY_SERVICE_ACCOUNT names the airflow-workloads service
    # account.
    GCP_PROJECT_STAGING: frozenset(
        {
            "ApplyDatasetProtectionTagsEntrypoint",
            "ApplyRowLevelPermissionsEntrypoint",
            "BigQueryRefreshEntrypoint",
            "DataflowMetricPruningEntrypoint",
            "DatasetCleanupEntrypoint",
            "DocumentUploadEntrypoint",
            "IngestCheckRawDataFlashingEntrypoint",
            "LLMDocumentExtractionSyncJobEntrypoint",
            "MetricExportTimelinessEntrypoint",
            "MetricViewExportEntrypoint",
            "RawDataChunkNormalizationEntrypoint",
            "RawDataFileChunkingEntrypoint",
            "RekeyTablesToCmekEntrypoint",
            "ReportAirflowEnvironmentAgeEntrypoint",
            "ReportSftpIngestReadyFileTimelinessEntrypoint",
            "UpdateBigQuerySourceTableSchemataEntrypoint",
            "UpdateLLMExtractionManagedViewGraphEntrypoint",
            "UpdateManagedViewGraphEntrypoint",
            "UpdateRawDataManagedViewGraphEntrypoint",
            "ValidateSourceTableDatasetsEntrypoint",
            "ValidationEntrypoint",
        }
    ),
    GCP_PROJECT_PRODUCTION: frozenset(),
}


def airflow_workloads_entrypoint_class_names() -> frozenset[str]:
    """Returns the entrypoints whose pods run on the airflow-workloads cluster
    in this Composer environment's project."""
    project_id = get_project_id()
    if project_id not in _AIRFLOW_WORKLOADS_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID:
        # Projects without an airflow-workloads cluster, such as the one unit
        # tests run under, keep every pod on the Composer cluster.
        return frozenset()
    return _AIRFLOW_WORKLOADS_ENTRYPOINT_CLASS_NAMES_BY_PROJECT_ID[project_id]


def runs_on_airflow_workloads_cluster(entrypoint_class_name: str) -> bool:
    """Returns whether pods for the entrypoint run on the airflow-workloads
    cluster in this Composer environment's project."""
    return entrypoint_class_name in airflow_workloads_entrypoint_class_names()


def get_airflow_workloads_kubernetes_hook() -> GKEKubernetesHook:
    """Returns a Kubernetes hook for the airflow-workloads cluster in this
    Composer environment's project.

    The hook connects to the control plane's DNS endpoint, the only endpoint
    the cluster serves, and authenticates as the Airflow worker's own Google
    identity.
    """
    cluster = GKEHook(location=AIRFLOW_WORKLOADS_CLUSTER_LOCATION).get_cluster(
        name=AIRFLOW_WORKLOADS_CLUSTER_NAME, project_id=get_project_id()
    )
    dns_endpoint = cluster.control_plane_endpoints_config.dns_endpoint_config.endpoint
    return GKEKubernetesHook(
        cluster_url=f"https://{dns_endpoint}",
        ssl_ca_cert=cluster.master_auth.cluster_ca_certificate,
        use_dns_endpoint=True,
    )
