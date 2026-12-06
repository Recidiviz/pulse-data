
locals {
  environment_to_project_id = tomap({
    staging = "recidiviz-staging"
    prod    = "recidiviz-123"
  })

  lower_state_code = replace(lower(var.state_code), "_", "-")
}

# Required permissions from https://cloud.google.com/storage-transfer/docs/cross-bucket-replication#grant-required-roles
data "google_storage_transfer_project_service_account" "default" {}

resource "google_project_iam_member" "data_transfer_sa_pubsub_editor" {
  project = var.project_id
  role    = "roles/pubsub.editor"
  member  = "serviceAccount:${data.google_storage_transfer_project_service_account.default.email}"
}

resource "google_project_iam_member" "data_transfer_sa_storage_admin" {
  project = var.project_id
  role    = "roles/storage.admin"
  member  = "serviceAccount:${data.google_storage_transfer_project_service_account.default.email}"
}

data "google_storage_project_service_account" "gcs_account" {}

resource "google_project_iam_member" "google_storage_sa_pubsub_editor" {
  project = var.project_id
  role    = "roles/pubsub.editor"
  member  = "serviceAccount:${data.google_storage_project_service_account.gcs_account.email_address}"
}

# Autokey KMS key handle for bucket encryption
resource "google_kms_key_handle" "raw_files_autokey" {
  provider = google-beta

  project                = var.project_id
  name                   = "${var.project_id}-raw-files"
  location               = var.region
  resource_type_selector = "storage.googleapis.com/Bucket"
}

module "gcs_bucket" {
  source = "../vendor/cloud-storage-bucket"

  project_id = var.project_id
  location   = var.region
  prefix     = var.project_id
  names      = ["raw-files"]
  # Raw state data, so the bucket is restricted under the Data Classification Policy.
  labels = {
    "data-classification" = "restricted"
  }
  logging = {
    log_bucket = "${var.project_id}-gcs-object-logs"
  }
  versioning = {
    "raw-files" = true
  }
  storage_class = "STANDARD"
  encryption_key_names = {
    "raw-files" = google_kms_key_handle.raw_files_autokey.kms_key
  }
  lifecycle_rules = [{
    action = {
      type = "Delete"
    }
    condition = {
      age = 30
    }
  }]
}

# Binds the org-wide `protection` tag so the catastrophic-delete deny policy blocks bucket
# deletion by humans. The bucket module is vendored, so the binding lives here rather than
# inside it. Tag binding locations must be lowercase: a multiregion "US" bucket takes "us".
resource "google_tags_location_tag_binding" "raw_files_protection" {
  parent    = "//storage.googleapis.com/projects/_/buckets/${module.gcs_bucket.name}"
  tag_value = "tagValues/281481200938210" # 448885369991/protection/managed-data
  location  = lower(var.region)
}

resource "google_project_iam_audit_config" "project" {
  project = var.project_id
  service = "storage.googleapis.com"
  audit_log_config {
    log_type = "DATA_WRITE"
  }
}

resource "google_storage_bucket_iam_member" "project-bucket-writer" {
  for_each = local.environment_to_project_id

  bucket = "${each.value}-direct-ingest-state-${local.lower_state_code}"
  role   = "roles/storage.legacyBucketWriter"
  member = "serviceAccount:${data.google_storage_transfer_project_service_account.default.email}"
}

# The transfer service reads the destination object before copying, so add the object viewer role.
resource "google_storage_bucket_iam_member" "project-bucket-object-viewer" {
  for_each = local.environment_to_project_id

  bucket = "${each.value}-direct-ingest-state-${local.lower_state_code}"
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${data.google_storage_transfer_project_service_account.default.email}"
}

resource "google_storage_transfer_job" "copy_to_project" {
  for_each    = local.environment_to_project_id
  description = "Copies ${var.state_code} data to ${each.key}."

  replication_spec {
    dynamic "object_conditions" {
      for_each = (
        var.replication_spec_include_prefixes_file_path != null || var.replication_spec_exclude_prefixes_file_path != null
      ) ? [1] : []

      content {
        include_prefixes = (
          var.replication_spec_include_prefixes_file_path != null
          ? split("\n", trimspace(file(var.replication_spec_include_prefixes_file_path)))
          : null
        )
        exclude_prefixes = (
          var.replication_spec_exclude_prefixes_file_path != null
          ? split("\n", trimspace(file(var.replication_spec_exclude_prefixes_file_path)))
          : null
        )
      }
    }

    gcs_data_source {
      bucket_name = module.gcs_bucket.name
    }
    gcs_data_sink {
      bucket_name = "${each.value}-direct-ingest-state-${local.lower_state_code}"
    }

    dynamic "transfer_options" {
      for_each = var.preserve_source_time_created_as_custom_time ? [1] : []
      content {
        metadata_options {
          # Preserve each source object's creation time as the destination's
          # customTime, which the ingest filename normalization Cloud Function reads
          # as the file's update_datetime.
          time_created = "TIME_CREATED_PRESERVE_AS_CUSTOM_TIME"
        }
      }
    }
  }

  logging_config {
    log_actions = [
      "COPY",
      "DELETE"
    ]
    log_action_states = [
      "SUCCEEDED",
      "FAILED"
    ]
  }

  depends_on = [google_project_iam_member.data_transfer_sa_pubsub_editor, google_project_iam_member.data_transfer_sa_storage_admin, google_project_iam_member.google_storage_sa_pubsub_editor, google_storage_bucket_iam_member.project-bucket-writer, google_storage_bucket_iam_member.project-bucket-object-viewer]
}
