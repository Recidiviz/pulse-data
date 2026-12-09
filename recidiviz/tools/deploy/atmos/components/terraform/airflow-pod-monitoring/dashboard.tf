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

# Cloud Monitoring dashboard for Airflow entrypoint pods, wherever they run: how
# many are running, how much of their CPU and memory requests they use, the
# capacity of the nodes under them, and their scheduling failures and
# preemptions.
resource "google_monitoring_dashboard" "airflow_pods" {
  project = var.project_id

  dashboard_json = templatefile(
    "${path.module}/dashboard.json.tftpl",
    {
      project_id = var.project_id
      # Nodes that Airflow pods can run on: each Composer cluster's
      # recidiviz-pod-node Autopilot nodes, and the workloads node pool of the
      # airflow-workloads cluster (airflow-workloads-kubernetes-cluster
      # component).
      capacity_node_name_regex = "gk3-.*-nap-.*|gke-airflow-workloads-workloads-.*"
      # Referencing the .name attributes (rather than hardcoding the strings)
      # makes the dashboard depend on the metrics, so they are created first.
      airflow_pod_preemptions_metric_type        = "logging.googleapis.com/user/${google_logging_metric.airflow_pod_preemptions.name}"
      airflow_pod_failed_scheduling_metric_type  = "logging.googleapis.com/user/${google_logging_metric.airflow_pod_failed_scheduling.name}"
      raw_data_pod_preemptions_metric_type       = "logging.googleapis.com/user/${google_logging_metric.raw_data_pod_preemptions.name}"
      raw_data_pod_failed_scheduling_metric_type = "logging.googleapis.com/user/${google_logging_metric.raw_data_pod_failed_scheduling.name}"
    }
  )
}

# The dashboard was created under this address, when it covered only raw data
# import pods.
moved {
  from = google_monitoring_dashboard.raw_data_import
  to   = google_monitoring_dashboard.airflow_pods
}
