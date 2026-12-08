# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2021 Recidiviz, Inc.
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

# The state code associated with the buckets and service accounts (ex: "US_TN").
variable "state_code" {
  type = string
}

# the project id associated with the buckets and service accounts (ex: "recidiviz-123").
variable "project_id" {
  type = string
}

# The preferred region for the instance (ex: "us-east4").
variable "region" {
  type = string
}

# Whether or not the project is in production.
variable "is_production" {
  type = bool
}

# The role to associate with the service accounts.
variable "state_admin_role" {
  type = string
}

# Object containing info from this state's manifest.yaml
variable "region_manifest" {
  type = object({
    environment = string
  })
}

variable "raw_data_storage_notification_topic_id" {
  type = string
}

# The Cloud Identity group resource name (in the "groups/<id>" format) for the
# state's BQ data access group. Used to add the Dataflow SA as a member for
# row-level access permissions.
variable "state_data_access_group_resource_name" {
  type = string
}

variable "use_cmek" {
  type    = bool
  default = false
}

# Whether the Dataflow service account gets roles on the specific buckets and
# datasets its pipelines use, in place of project-wide BigQuery, Storage and viewer
# roles.
variable "narrow_dataflow_roles" {
  type    = bool
  default = false
}

# The state's activity_dropped_identities dataset, which its activity ingest
# pipeline writes. Pass it from the dataset registry module's output so the
# Dataflow grant on it waits until Terraform has created the dataset.
variable "activity_dropped_identities_dataset_id" {
  type = string
}

# The state's identity_service_export dataset, which its activity ingest
# pipeline reads. Pass it from the dataset registry module's output for the same
# reason as activity_dropped_identities_dataset_id.
variable "identity_service_export_dataset_id" {
  type = string
}

# Tables in supplemental_data that the state's supplemental pipelines write.
# supplemental_data holds every state's supplemental output, so the Dataflow
# account gets these tables only, not the whole dataset.
variable "supplemental_output_tables" {
  type    = list(string)
  default = []
}

locals {
  lower_state_code            = replace(lower(var.state_code), "_", "-")
  direct_ingest_formatted_str = "direct-ingest-state-${local.lower_state_code}"
  is_ingest_launched          = (!var.is_production || var.region_manifest.environment == "production")

  # Every Dataflow flex template job uses these two buckets as its tempLocation and
  # stagingLocation (PipelineParameters.flex_template_launch_body).
  dataflow_working_buckets = toset([
    "${var.project_id}-dataflow-templates-temporary",
    "${var.project_id}-dataflow-templates",
  ])

  # Datasets the state's ingest and metrics pipelines read without writing to.
  dataflow_read_datasets = toset([
    "${lower(var.state_code)}_raw_data",
    "${lower(var.state_code)}_raw_data_secondary",
    "${lower(var.state_code)}_identity_overrides",
    var.identity_service_export_dataset_id,
  ])

  # Datasets the state's ingest and metrics pipelines load into. dataflow_metrics
  # holds every state's metrics, so this grant still lets one state's account write
  # another state's metrics rows.
  dataflow_write_datasets = toset([
    "${lower(var.state_code)}_ingest_view_results",
    "${lower(var.state_code)}_state",
    "${lower(var.state_code)}_normalized_state",
    "${lower(var.state_code)}_identity_ingest_view_results",
    "${lower(var.state_code)}_identity_fragment",
    "${lower(var.state_code)}_identity_cluster",
    "${lower(var.state_code)}_identity_rejections",
    var.activity_dropped_identities_dataset_id,
    "dataflow_metrics",
  ])

  # A sandbox run writes to "<sandbox_prefix>_<dataset>" copies of the ingest,
  # identity ingest and metrics pipelines' output datasets
  # (BigQueryAddressOverrides.format_sandbox_dataset), and its metrics pipelines read
  # back the sandbox normalized_state copy. dataflow_metrics holds every state's
  # rows, so its sandbox copies are open to every state's account. supplemental_data
  # is not listed: no account has a grant on the real dataset, and its sandbox copies
  # can hold one state's rows.
  dataflow_sandbox_dataset_suffixes = [
    "_${lower(var.state_code)}_ingest_view_results",
    "_${lower(var.state_code)}_state",
    "_${lower(var.state_code)}_normalized_state",
    "_${lower(var.state_code)}_activity_dropped_identities",
    "_${lower(var.state_code)}_identity_ingest_view_results",
    "_${lower(var.state_code)}_identity_fragment",
    "_${lower(var.state_code)}_identity_cluster",
    "_${lower(var.state_code)}_identity_rejections",
    "_${lower(var.state_code)}_identity_service_export",
    "_${lower(var.state_code)}_identity_overrides",
    "_dataflow_metrics",
  ]

  # IAM allows at most 12 logical operators in one condition, so datasets and
  # tables get separate bindings. Table names come from extract() so that a table
  # whose own name ends in one of the suffixes does not match.
  dataflow_sandbox_dataset_conditions = {
    dataset = join(" || ", [
      for suffix in local.dataflow_sandbox_dataset_suffixes :
      "resource.name.endsWith(\"${suffix}\")"
    ])
    table = join(" || ", [
      for suffix in local.dataflow_sandbox_dataset_suffixes :
      "resource.name.extract(\"/datasets/{dataset}/tables/\").endsWith(\"${suffix}\")"
    ])
  }
}
