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

resource "google_service_account" "service-account" {
  account_id   = local.direct_ingest_formatted_str
  display_name = "A service account for ${var.state_code} Direct Ingest."
}


resource "google_storage_bucket_iam_member" "direct-ingest-buckets-member" {
  bucket = module.direct-ingest-bucket.name
  role   = var.state_admin_role
  member = "serviceAccount:${google_service_account.service-account.email}"
}

resource "google_storage_bucket_iam_member" "secondary-ingest-buckets-member" {
  bucket = module.secondary-direct-ingest-bucket.name
  role   = var.state_admin_role
  member = "serviceAccount:${google_service_account.service-account.email}"
}

resource "google_storage_bucket_iam_member" "prod-only-testing-direct-ingest-buckets-member" {
  count  = var.is_production ? 1 : 0
  bucket = module.prod-only-testing-direct-ingest-bucket[count.index].name
  role   = var.state_admin_role
  member = "serviceAccount:${google_service_account.service-account.email}"
}

resource "google_service_account" "dataflow_service_account" {
  account_id   = "${local.direct_ingest_formatted_str}-df"
  display_name = "A service account for ${var.state_code} Direct Ingest in Dataflow."
}

# Project-wide roles for the Dataflow service account. They reach every state's
# buckets and datasets, so narrow_dataflow_roles swaps them for the grants in the
# next section.
resource "google_project_iam_member" "bigquery_read_write_admin" {
  count   = var.narrow_dataflow_roles ? 0 : 1
  project = var.project_id
  role    = "roles/bigquery.admin"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "dataflow_service_agent" {
  count   = var.narrow_dataflow_roles ? 0 : 1
  project = var.project_id
  role    = "roles/dataflow.serviceAgent"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

# roles/dataflow.worker includes storage.objects.get, storage.objects.create and
# storage.buckets.get for the whole project, so the account can still read and
# create objects in every bucket while it holds this role.
resource "google_project_iam_member" "dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "storage_object_admin" {
  count   = var.narrow_dataflow_roles ? 0 : 1
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "viewer" {
  count   = var.narrow_dataflow_roles ? 0 : 1
  project = var.project_id
  role    = "roles/viewer"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "cloudprofiler_agent" {
  count   = var.narrow_dataflow_roles ? 0 : 1
  project = var.project_id
  role    = "roles/cloudprofiler.agent"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

moved {
  from = google_project_iam_member.bigquery_read_write_admin
  to   = google_project_iam_member.bigquery_read_write_admin[0]
}

moved {
  from = google_project_iam_member.dataflow_service_agent
  to   = google_project_iam_member.dataflow_service_agent[0]
}

moved {
  from = google_project_iam_member.storage_object_admin
  to   = google_project_iam_member.storage_object_admin[0]
}

moved {
  from = google_project_iam_member.viewer
  to   = google_project_iam_member.viewer[0]
}

moved {
  from = google_project_iam_member.cloudprofiler_agent
  to   = google_project_iam_member.cloudprofiler_agent[0]
}

# Narrow roles for the Dataflow service account: the working buckets, the worker
# image, and the state's own datasets.
resource "google_storage_bucket_iam_member" "dataflow_working_buckets" {
  for_each = var.narrow_dataflow_roles ? local.dataflow_working_buckets : toset([])
  bucket   = each.value
  role     = "roles/storage.objectAdmin"
  member   = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_artifact_registry_repository_iam_member" "dataflow_worker_image" {
  count      = var.narrow_dataflow_roles ? 1 : 0
  project    = var.project_id
  location   = "us"
  repository = "dataflow"
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

# Sandbox pipelines run as the same account and pull their worker image from
# dataflow-dev, which holds the images that sandbox runs build.
resource "google_artifact_registry_repository_iam_member" "dataflow_sandbox_worker_image" {
  count      = var.narrow_dataflow_roles ? 1 : 0
  project    = var.project_id
  location   = "us"
  repository = "dataflow-dev"
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "dataflow_metric_writer" {
  count   = var.narrow_dataflow_roles ? 1 : 0
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_project_iam_member" "dataflow_viewer" {
  count   = var.narrow_dataflow_roles ? 1 : 0
  project = var.project_id
  role    = "roles/dataflow.viewer"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

# Beam's ReadFromBigQuery creates and deletes a temporary dataset on every read, so
# the account needs bigquery.datasets.create on the project as well as the right to
# run jobs. roles/bigquery.user carries both and no access to table data.
resource "google_project_iam_member" "dataflow_bigquery_user" {
  count   = var.narrow_dataflow_roles ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.user"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_bigquery_dataset_iam_member" "dataflow_read_datasets" {
  for_each   = var.narrow_dataflow_roles ? local.dataflow_read_datasets : toset([])
  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

resource "google_bigquery_dataset_iam_member" "dataflow_write_datasets" {
  for_each   = var.narrow_dataflow_roles ? local.dataflow_write_datasets : toset([])
  project    = var.project_id
  dataset_id = each.value
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.dataflow_service_account.email}"
}

# Sandbox output datasets are named by the engineer at run time, so a
# dataset-level grant cannot name them. These project-level grants match any
# dataset whose name ends in one of the state's output dataset names after a
# prefix, and the tables in it.
resource "google_project_iam_member" "dataflow_sandbox_datasets" {
  for_each = (
    var.narrow_dataflow_roles
    ? local.dataflow_sandbox_dataset_conditions
    : {}
  )
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"

  condition {
    title       = "${var.state_code} sandbox ${each.key}s"
    description = "Sandbox copies of the ${var.state_code} Dataflow pipelines' output datasets."
    expression  = "resource.type == \"bigquery.googleapis.com/${title(each.key)}\" && (${each.value})"
  }
}

# A load job into an existing table can also check permissions on its dataset,
# so the condition matches the supplemental_data dataset itself and the state's
# output tables in it, plus those tables in sandbox copies of supplemental_data.
# Another state's tables in that dataset do not match.
resource "google_project_iam_member" "dataflow_supplemental_output" {
  count   = var.narrow_dataflow_roles && length(var.supplemental_output_tables) > 0 ? 1 : 0
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.dataflow_service_account.email}"

  condition {
    title       = "${var.state_code} supplemental output tables"
    description = "The supplemental_data dataset and the ${var.state_code} supplemental pipelines' output tables, including in sandbox copies of supplemental_data."
    expression = join(" || ", concat(
      ["(resource.type == \"bigquery.googleapis.com/Dataset\" && resource.name.endsWith(\"/datasets/supplemental_data\"))"],
      [
        for table in var.supplemental_output_tables :
        "resource.name.endsWith(\"/datasets/supplemental_data/tables/${table}\")"
      ],
      [
        for table in var.supplemental_output_tables :
        "resource.name.endsWith(\"_supplemental_data/tables/${table}\")"
      ],
    ))
  }
}

# Automatically add the Dataflow service account to the state's data access
# group so it has the correct BigQuery row-level access permissions.
# See https://github.com/Recidiviz/pulse-data/issues/67067
resource "google_cloud_identity_group_membership" "dataflow_sa_state_data_group" {
  group = var.state_data_access_group_resource_name

  preferred_member_key {
    id = google_service_account.dataflow_service_account.email
  }

  roles {
    name = "MEMBER"
  }
}
