# Recidiviz - a data platform for criminal justice reform
# Copyright (C) 2022 Recidiviz, Inc.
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

resource "google_cloud_scheduler_job" "update_long_term_backups" {
  name = "update-long-term-backups"
  # Runs at a time when it's unlikely someone will be running the flashing checklist, to avoid
  # 'Operation failed because another operation was already in progress' errors.
  schedule         = "0 23 * * 1" # Every Monday 23:00
  description      = "Create new long-term backup and delete oldest long-term backup"
  time_zone        = "America/Los_Angeles"
  attempt_deadline = "600s" # 10 minutes

  retry_config {
    # Cloud Scheduler does not retry unless retry_count is set; the backoff
    # fields have no effect without it. A cold start on the scaled-to-zero
    # Cloud Run service can return a 500 before the request reaches the app.
    retry_count          = 3
    min_backoff_duration = "60s"
    max_doublings        = 5
  }

  http_target {
    uri         = "${local.application_data_import_url}/backup_manager/update_long_term_backups"
    http_method = "GET"

    oidc_token {
      service_account_email = google_service_account.application_data_import_cloud_run.email
    }
  }
}


resource "google_cloud_scheduler_job" "hydrate_admin_panel_cache" {
  name             = "hydrate-admin-panel-cache"
  schedule         = "*/15 * * * *" # Every 15 minutes
  description      = "[Admin Panel] Hydrate cache"
  time_zone        = "America/Los_Angeles"
  attempt_deadline = "600s" # 10 minutes

  retry_config {
    min_backoff_duration = "30s"
    max_doublings        = 5
  }

  # when this cron job runs, create and run a Batch job
  http_target {
    http_method = "POST"
    uri         = "https://${var.us_central_region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.admin_panel_hydrate_cache.name}:run"

    headers = {
      "Content-Type" = "application/json"
    }

    oauth_token {
      service_account_email = google_service_account.admin_panel_cloud_run.email
    }
  }
}

# Create a new service account to execute scheduled jobs
resource "google_service_account" "cloud_scheduler" {
  account_id   = "cloud-scheduler-service-acct"
  display_name = "Cloud Scheduler Service Account"
  description  = <<EOT
Service Account that acts as the identity for Cloud Scheduler jobs.
The account and its IAM policies are managed in Terraform.
EOT
}

resource "google_project_iam_member" "cloud_scheduler_iam" {
  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = "serviceAccount:${google_service_account.cloud_scheduler.email}"
}

resource "google_cloud_scheduler_job" "us_tn_export_caf_scores_to_ingest" {
  name             = "us-tn-export-caf-scores-to-ingest"
  schedule         = "0 23 * * *" # 11pm Pacific -> 1 am Central
  description      = "[US_TN] Export user-generated CAF data from postgres to ingest bucket"
  time_zone        = "America/Los_Angeles"
  attempt_deadline = "600s" # 10 minutes, but runs in a dozen seconds in practice

  retry_config {
    min_backoff_duration = "15s"
    max_doublings        = 5
  }

  # When this cron job runs, execute the workflow "tennessee_transfer_caf_scores_to_ingest"
  http_target {
    http_method = "POST"
    uri         = "https://workflowexecutions.googleapis.com/v1/projects/${var.project_id}/locations/${var.us_central_region}/workflows/${google_workflows_workflow.tennessee_transfer_caf_scores_to_ingest.name}/executions"

    headers = {
      "Content-Type" = "application/octet-stream"
      "User-Agent"   = "Google-Cloud-Scheduler"
    }

    oauth_token {
      service_account_email = google_service_account.cloud_scheduler.email
    }
  }

}

locals {
  # Found at https://console.cloud.google.com/apis/credentials (IAP-admin-panel-load-balancer-backend-default)
  cloud_run_iap_client = local.is_production ? "688733534196-uol4tvqcb345md66joje9gfgm26ufqj6.apps.googleusercontent.com" : "984160736970-4vg3gpqmskvpkhqim39b8kp8e4ommu94.apps.googleusercontent.com"
}

# Triggers the daily Workflows-configuration spreadsheet pull. Production-only,
# matching the google_cloud_run_v2_job.workflows_configuration_data_pull gate.
resource "google_cloud_scheduler_job" "workflows_configuration_data_pull_trigger" {
  count            = var.project_id == "recidiviz-123" ? 1 : 0
  name             = "workflows-configuration-data-pull-scheduler-trigger"
  description      = "[Workflows] Daily configuration data pull to the reference spreadsheet"
  schedule         = "0 8 * * *"
  time_zone        = "Etc/UTC"
  attempt_deadline = "180s"

  http_target {
    http_method = "POST"
    uri         = "https://${var.us_central_region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.workflows_configuration_data_pull[0].name}:run"

    headers = {
      "Content-Type" = "application/json"
    }

    oauth_token {
      service_account_email = google_service_account.cloud_run.email
    }
  }
}

resource "google_cloud_scheduler_job" "intercom_data_export" {
  name             = "intercom-data-export"
  schedule         = "0 0 * * *" # Every day at 12 am PT
  description      = "[Intercom] Execute daily Intercom data export."
  time_zone        = "US/Pacific"
  attempt_deadline = "600s" # 10 minutes

  http_target {
    http_method = "POST"
    uri         = "https://${var.us_central_region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.intercom_data_export.name}:run"

    oauth_token {
      service_account_email = google_service_account.cloud_run.email
    }
  }
}
