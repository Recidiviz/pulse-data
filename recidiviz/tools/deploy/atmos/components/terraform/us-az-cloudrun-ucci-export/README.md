# `us-az-cloudrun-ucci-export`

This creates a Cloud Run job that pulls US_AZ's ORAS Community Supervision Tool
assessments from the University of Cincinnati Corrections Institute (UCCI) Risk
Assessment API and uploads them as a raw data CSV to the isolated direct ingest
bucket in the same project. It also creates a Cloud Scheduler job that runs the
export job, the Secret Manager secrets that hold the UCCI API credentials, and a
grant that lets this project's Cloud Run service agent pull the job's image from
the `appengine` repository in `registry_project_id`.

It expects a standalone ingest project for this state, with the Secret Manager,
Cloud Run, and Cloud Scheduler services enabled, and an isolated direct ingest
bucket in that project.

Terraform creates the secrets but not their values. After the first apply, add
UCCI's production client id and client secret as versions of
`us_az_ucci_client_id` and `us_az_ucci_client_secret`.

## Variables

| Name                    | Type     | Help                                                            |
| ----------------------- | -------- | --------------------------------------------------------------- |
| `project_id`            | `string` | Project we are provisioning to                                  |
| `region`                | `string` | Region we are provisioning to                                   |
| `ingest_bucket_name`    | `string` | The ingest bucket to upload files to                            |
| `service_account_email` | `string` | Email of the service account to use for execution               |
| `registry_project_id`   | `string` | The project ID of the registry to pull the Docker image from    |
| `run_schedule`          | `string` | The schedule for the Cloud Scheduler job in cron format in UTC  |
