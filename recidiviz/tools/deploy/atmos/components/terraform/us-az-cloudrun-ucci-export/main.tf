resource "google_secret_manager_secret" "ucci_credentials" {
  for_each  = toset(["us_az_ucci_client_id", "us_az_ucci_client_secret"])
  project   = var.project_id
  secret_id = each.value

  replication {
    user_managed {
      replicas {
        location = var.region
      }
    }
  }
}

resource "google_secret_manager_secret_iam_member" "cloud_run_ucci_secret_accessor" {
  for_each  = google_secret_manager_secret.ucci_credentials
  project   = var.project_id
  secret_id = each.value.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.service_account_email}"
}

resource "google_cloud_run_v2_job" "us_az_export_ucci_assessments_to_gcs" {
  name     = "us-az-export-ucci-assessments-to-gcs"
  location = var.region
  project  = var.project_id
  provider = google-beta

  template {
    template {
      service_account = var.service_account_email
      timeout         = "1800s"
      max_retries     = 1
      containers {
        image   = "us-docker.pkg.dev/${var.registry_project_id}/appengine/default:latest"
        command = ["uv"]
        args    = ["run", "python", "-m", "recidiviz.entrypoints.ingest.us_az_ucci_assessments_export", "--destination-bucket", var.ingest_bucket_name, "--dry-run", "False"]
        resources {
          limits = {
            cpu    = "1000m"
            memory = "2Gi"
          }
        }
      }
    }
  }

  lifecycle {
    ignore_changes = [
      launch_stage,
    ]
  }

  # Cloud Run checks that its service agent can pull the image when it creates
  # the job, so the job fails to create if the image read grant does not exist yet.
  depends_on = [google_artifact_registry_repository_iam_member.cloud_run_image_reader]
}

resource "google_cloud_scheduler_job" "us_az_trigger_ucci_export_job" {
  name      = "us-az-trigger-ucci-export-job"
  project   = var.project_id
  schedule  = var.run_schedule
  region    = var.region
  time_zone = "UTC"

  http_target {
    uri         = "https://${google_cloud_run_v2_job.us_az_export_ucci_assessments_to_gcs.location}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.us_az_export_ucci_assessments_to_gcs.name}:run"
    http_method = "POST"

    oauth_token {
      service_account_email = var.service_account_email
    }

    headers = {
      "Content-Type" = "application/json"
    }
  }
}

resource "google_cloud_run_v2_job_iam_member" "cloud_scheduler_invoker" {
  project  = var.project_id
  location = google_cloud_run_v2_job.us_az_export_ucci_assessments_to_gcs.location
  name     = google_cloud_run_v2_job.us_az_export_ucci_assessments_to_gcs.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${var.service_account_email}"
}

data "google_project" "project" {
  project_id = var.project_id
}

# The job runs an image from another project's registry, so this project's Cloud Run
# service agent needs to read that registry to pull it.
resource "google_artifact_registry_repository_iam_member" "cloud_run_image_reader" {
  project    = var.registry_project_id
  location   = "us"
  repository = "appengine"
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:service-${data.google_project.project.number}@serverless-robot-prod.iam.gserviceaccount.com"
}
