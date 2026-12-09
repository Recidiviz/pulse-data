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

# Logs-based metrics that count Kubernetes scheduler events for Airflow pods. GKE
# writes pod lifecycle events to the events log; these count the two that show a
# cluster short of capacity, Preempted and FailedScheduling, and feed the
# dashboard's last row.
#
# The airflow_pod_* metrics cover every Airflow pod. The raw_data_pod_* metrics
# cover only raw data import pods and were added for the
# raw_data_chunk_normalization pod-preemption flakiness (OBT-2245).

locals {
  # Namespaces Airflow entrypoint pods run in: the airflow-workloads cluster's
  # namespace, and the one every Composer environment's own cluster has.
  airflow_pod_events_filter = <<-EOT
    resource.type="k8s_pod"
    resource.labels.namespace_name=("airflow-workloads" OR "composer-user-workloads")
    NOT jsonPayload.involvedObject.name=~"^warm-pool-"
  EOT

  # KubernetesPodOperator names a pod after its task and appends a random
  # suffix: raw-data-chunk-normalization-x7k2p9qa -> raw-data-chunk-normalization.
  # Events carry the pod's name but not its labels, so the task is the closest
  # thing to the entrypoint available here.
  airflow_pod_task_extractor = "REGEXP_EXTRACT(jsonPayload.involvedObject.name, \"^(.*)-[a-z0-9]+$\")"
}

resource "google_logging_metric" "airflow_pod_preemptions" {
  project     = var.project_id
  name        = "airflow_pod_preemptions"
  description = "Count of Kubernetes Preempted events for Airflow entrypoint pods. Used by the Airflow Pods monitoring dashboard."

  filter = <<-EOT
    log_id("events")
    jsonPayload.reason="Preempted"
    ${local.airflow_pod_events_filter}
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"

    labels {
      key         = "task"
      value_type  = "STRING"
      description = "Airflow task the preempted pod ran, taken from the pod's name."
    }
  }

  label_extractors = {
    "task" = local.airflow_pod_task_extractor
  }
}

# A few of these while a node pool scales up are normal; a sustained run means
# pods cannot be placed.
resource "google_logging_metric" "airflow_pod_failed_scheduling" {
  project     = var.project_id
  name        = "airflow_pod_failed_scheduling"
  description = "Count of Kubernetes FailedScheduling events for Airflow entrypoint pods. Used by the Airflow Pods monitoring dashboard and the airflow-workloads failed scheduling alert."

  filter = <<-EOT
    log_id("events")
    jsonPayload.reason="FailedScheduling"
    ${local.airflow_pod_events_filter}
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"

    labels {
      key         = "task"
      value_type  = "STRING"
      description = "Airflow task the unschedulable pod ran, taken from the pod's name."
    }
  }

  label_extractors = {
    "task" = local.airflow_pod_task_extractor
  }
}

# Counter of Preempted events for raw-data import pods. A spike here is the
# chunk-normalization preemption we are trying to eliminate.
resource "google_logging_metric" "raw_data_pod_preemptions" {
  project     = var.project_id
  name        = "raw_data_pod_preemptions"
  description = "Count of Kubernetes Preempted events for raw-data import pods (raw-data-file-chunking / raw-data-chunk-normalization). Used by the Airflow Pods monitoring dashboard."

  filter = <<-EOT
    log_id("events")
    jsonPayload.reason="Preempted"
    jsonPayload.involvedObject.name:"raw-data-"
    NOT jsonPayload.involvedObject.name=~"^warm-pool-"
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"

    labels {
      key         = "step"
      value_type  = "STRING"
      description = "Raw-data import step the preempted pod belongs to (file-chunking or chunk-normalization)."
    }
  }

  label_extractors = {
    # raw-data-chunk-normalization-<suffix> -> chunk-normalization
    "step" = "REGEXP_EXTRACT(jsonPayload.involvedObject.name, \"raw-data-(file-chunking|chunk-normalization)\")"
  }
}

# Counter of FailedScheduling events for raw-data import pods. These fire during
# the node-provisioning scramble (e.g. "Insufficient cpu") that precedes the
# preemptions, and motivate the warm capacity pool (OBT-35079).
resource "google_logging_metric" "raw_data_pod_failed_scheduling" {
  project     = var.project_id
  name        = "raw_data_pod_failed_scheduling"
  description = "Count of Kubernetes FailedScheduling events for raw-data import pods. Used by the Airflow Pods monitoring dashboard."

  filter = <<-EOT
    log_id("events")
    jsonPayload.reason="FailedScheduling"
    jsonPayload.involvedObject.name:"raw-data-"
    NOT jsonPayload.involvedObject.name=~"^warm-pool-"
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"

    labels {
      key         = "step"
      value_type  = "STRING"
      description = "Raw-data import step the unschedulable pod belongs to (file-chunking or chunk-normalization)."
    }
  }

  label_extractors = {
    "step" = "REGEXP_EXTRACT(jsonPayload.involvedObject.name, \"raw-data-(file-chunking|chunk-normalization)\")"
  }
}
