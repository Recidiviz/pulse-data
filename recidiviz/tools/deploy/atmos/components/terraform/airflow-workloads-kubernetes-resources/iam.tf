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

locals {
  # Project roles for the pods' service account. Pods used to run as the
  # Compute Engine default service account, whose access came mostly from
  # roles/editor; this list names what the entrypoints use instead.
  workload_project_roles = [
    # Jobs, datasets, tables, row access policies, and CMEK rekeying.
    "roles/bigquery.admin",
    "roles/storage.objectAdmin",
    "roles/storage.bucketViewer",
    "roles/secretmanager.secretAccessor",
    # The Cloud SQL Auth Proxy sidecar connects as the pod.
    "roles/cloudsql.client",
    # LLMDocumentExtractionSyncJobEntrypoint calls Vertex AI.
    "roles/aiplatform.user",
    # IdentityServiceExportEntrypoint calls the identity service behind IAP.
    "roles/iap.httpsResourceAccessor",
    "roles/monitoring.metricWriter",
    # MetricExportTimelinessEntrypoint reads the export file age metric back to
    # tell a newly added export from one whose file has gone missing.
    "roles/monitoring.viewer",
    "roles/cloudtrace.agent",
    "roles/logging.logWriter",
    # The EOMIS writeback entrypoint lists Cloud Run job executions.
    "roles/run.viewer",
    # ReportAirflowEnvironmentAgeEntrypoint lists Composer environments.
    "roles/composer.user",
  ]
}

resource "google_service_account" "airflow_workloads" {
  project      = var.project_id
  account_id   = "airflow-workloads"
  display_name = "Airflow entrypoint pods in the airflow-workloads GKE cluster"
}

resource "google_service_account_iam_member" "workload_identity" {
  service_account_id = google_service_account.airflow_workloads.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[${local.namespace}/${local.kubernetes_service_account_name}]"
}

resource "google_project_iam_member" "workload" {
  for_each = toset(local.workload_project_roles)

  project = var.project_id
  role    = each.value
  member  = google_service_account.airflow_workloads.member
}

resource "google_tags_tag_value_iam_member" "workload_protection_tag_user" {
  tag_value = var.protection_tag_value_id
  role      = "roles/resourcemanager.tagUser"
  member    = google_service_account.airflow_workloads.member
}

# Reaching the control plane through its DNS endpoint is an IAM check. What the
# worker may then do inside the cluster comes from the namespace Role in
# main.tf, so this role carries nothing beyond finding and connecting to it.
resource "google_project_iam_custom_role" "cluster_connect" {
  project     = var.project_id
  role_id     = "airflowWorkloadsClusterConnect"
  title       = "Airflow Workloads Cluster Connect"
  description = "Look up a GKE cluster and connect to its DNS endpoint."
  permissions = [
    "container.clusters.get",
    "container.clusters.connect",
  ]
}

resource "google_project_iam_member" "composer_cluster_connect" {
  project = var.project_id
  role    = google_project_iam_custom_role.cluster_connect.id
  member  = "serviceAccount:${local.composer_service_account_email}"
}
