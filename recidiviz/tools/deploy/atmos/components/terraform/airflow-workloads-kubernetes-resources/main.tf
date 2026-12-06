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
  # Must match AIRFLOW_WORKLOADS_NAMESPACE and
  # AIRFLOW_WORKLOADS_SERVICE_ACCOUNT_NAME in
  # recidiviz/airflow/dags/utils/airflow_workloads_cluster.py.
  namespace                       = "airflow-workloads"
  kubernetes_service_account_name = "airflow-workloads"

  # Composer runs Airflow workers as the Compute Engine default service
  # account (node_config.service_account in
  # recidiviz/tools/deploy/terraform/cloud-composer.tf).
  composer_service_account_email = "${data.google_project.project.number}-compute@developer.gserviceaccount.com"
}

data "google_project" "project" {
  project_id = var.project_id
}

resource "kubernetes_namespace_v1" "airflow_workloads" {
  metadata {
    name = local.namespace
  }
}

resource "kubernetes_service_account_v1" "airflow_workloads" {
  metadata {
    name      = local.kubernetes_service_account_name
    namespace = kubernetes_namespace_v1.airflow_workloads.metadata[0].name
    annotations = {
      "iam.gke.io/gcp-service-account" = google_service_account.airflow_workloads.email
    }
  }
}

# What an Airflow worker needs to launch a pod, follow it, and clean it up.
resource "kubernetes_role_v1" "pod_launcher" {
  metadata {
    name      = "airflow-pod-launcher"
    namespace = kubernetes_namespace_v1.airflow_workloads.metadata[0].name
  }

  rule {
    api_groups = [""]
    resources  = ["pods"]
    verbs      = ["create", "get", "list", "watch", "patch", "delete"]
  }

  rule {
    api_groups = [""]
    resources  = ["pods/log"]
    verbs      = ["get", "list"]
  }

  rule {
    api_groups = [""]
    resources  = ["events"]
    verbs      = ["get", "list", "watch"]
  }
}

resource "kubernetes_role_binding_v1" "composer_pod_launcher" {
  metadata {
    name      = "composer-airflow-pod-launcher"
    namespace = kubernetes_namespace_v1.airflow_workloads.metadata[0].name
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = kubernetes_role_v1.pod_launcher.metadata[0].name
  }

  subject {
    api_group = "rbac.authorization.k8s.io"
    kind      = "User"
    name      = local.composer_service_account_email
  }
}
