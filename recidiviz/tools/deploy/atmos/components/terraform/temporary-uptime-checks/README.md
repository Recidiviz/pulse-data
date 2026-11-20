# `temporary-uptime-checks`

Temporary home for the `google_monitoring_uptime_check_config` resources that
normally live in `recidiviz/tools/deploy/terraform/uptime-checks.tf`.

On 2026-11-20 the Cloud Monitoring Uptime API began returning
`403 The current project does not allow access to the Uptime API` for every
project inside an Assured Workloads folder, which includes `recidiviz-staging`
and `recidiviz-123`. Terraform refreshes every resource in a root module's
state when it plans, so that error failed every plan and apply of the main
root module. Holding the uptime checks in their own state confines the failure
to this component.

The checks themselves keep running and keep emitting the
`uptime_check/check_passed` and `uptime_check/time_until_ssl_cert_expires`
metrics that the `data-platform-alerting` policies read. Only the API that
reads and writes their configuration is blocked.

## Deployed to

`recidiviz-staging` and `recidiviz-123`, via the matching stack manifests under
`recidiviz/tools/deploy/atmos/stacks/`.

## How the state got here

`recidiviz/tools/deploy/oneoffs/migrate_uptime_checks_to_atmos.sh` moved the
resources between the two state files without calling the Uptime API. Nothing
was imported, destroyed, or recreated.

## Planning while the Uptime API is blocked

A normal plan refreshes the checks and fails with the 403. Skip the refresh to
compare the configuration against the stored state only.

```bash
atmos terraform plan temporary-uptime-checks -s recidiviz-staging -- -refresh=false
```

Do not apply a change to these checks until the API works again; creates,
updates, and deletes go through the same blocked API.

## Moving back

TODO(#112660): Once `gcloud monitoring uptime list-configs --project=recidiviz-staging`
succeeds, move the resources back into the main root module's state, restore
`uptime-checks.tf` there, and delete this component, its stack entries, and its
state objects under `gs://recidiviz-devops-tf-state/projects/*/temporary-uptime-checks/`.
