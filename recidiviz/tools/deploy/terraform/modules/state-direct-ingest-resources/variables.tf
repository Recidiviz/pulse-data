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

# Whether the state's own upload job signs in as the Dataflow service account, so
# that account needs write access to the state's ingest bucket. Only read when
# narrow_dataflow_roles is true; the project-wide roles cover it otherwise.
variable "state_uploads_as_dataflow_account" {
  type    = bool
  default = false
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
  ])

  # Datasets the state's ingest and metrics pipelines load into. dataflow_metrics
  # holds every state's metrics, so this grant still lets one state's account write
  # another state's metrics rows.
  dataflow_write_datasets = toset([
    "${lower(var.state_code)}_ingest_view_results",
    "${lower(var.state_code)}_state",
    "${lower(var.state_code)}_normalized_state",
    "dataflow_metrics",
  ])
}
