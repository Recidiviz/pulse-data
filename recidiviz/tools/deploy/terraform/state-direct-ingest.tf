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

# Creates an "ingest bucket" for each state and instance, which serve as the 
# initial depository for data that is sent to Recidiviz (through SFTP or directly pushing).
# The raw data DAG will import these files' contents into BigQuery and then move the files to 
# the "storage bucket" defined by the module "direct-ingest-state-storage" in cloud-storage.tf

# Note that var.direct_ingest_region is a GCP region not to be confused with 
# a "direct ingest region" comprised of a state code and instance elsewhere in the codebase.

# TODO(#6160): Rename this module to better reflect what it actually is doing for us.
module "state_direct_ingest_buckets_and_accounts" {
  for_each = toset(keys(local.direct_ingest_region_manifests_to_deploy))
  source   = "./modules/state-direct-ingest-resources"

  state_code                             = each.key
  region                                 = var.direct_ingest_region
  is_production                          = local.is_production
  project_id                             = var.project_id
  state_admin_role                       = google_project_iam_custom_role.state-admin-role.name
  region_manifest                        = local.direct_ingest_region_manifests_to_deploy[each.key]
  raw_data_storage_notification_topic_id = google_pubsub_topic.raw_data_storage_notification_topic.id
  # Restricted states get their state-specific group; non-restricted states get
  # the shared default-state group for access to non-restricted rows in
  # state-agnostic BQ tables.
  state_data_access_group_resource_name = (
    contains(local.restricted_access_states, each.key)
    ? local.state_data_access_group_resource_names[each.key]
    : local.default_state_data_group_resource_name
  )
  use_cmek = true

  # Arizona is the first state on the narrow roles. Its own upload job signs in as
  # the Dataflow service account, so that account keeps access to the Arizona
  # ingest bucket.
  narrow_dataflow_roles             = each.key == "US_AZ"
  state_uploads_as_dataflow_account = each.key == "US_AZ"
}

# Add the CI/CD Cloud Build service account as a MANAGER of every state data
# access group so that Terraform (run via Cloud Build) has permission to manage
# group memberships (e.g. adding Dataflow SAs as members above).
#
# This is done at the top level rather than inside the per-state module because
# non-restricted states share the default group, and having multiple module
# instances create the same membership would conflict.
locals {
  # Collect all unique legacy group resource names: state-specific groups + the
  # default group. This set feeds the for_each below, so every value must be
  # known at plan time. TF-managed groups are excluded because their resource
  # names are only known at apply time. Their CI/CD memberships live in
  # state-data-access-groups.tf, keyed by state code instead.
  # compact() drops the empty-string fallback the public mirror uses for the
  # default group resource name.
  all_data_access_group_resource_names = toset(compact(concat(
    values(local.legacy_state_data_access_group_resource_names),
    [local.default_state_data_group_resource_name],
  )))
}

# Note: the PR-commenter SA (terraform-plan-pr-commenter@…) also needs read
# access to these groups so its `terraform plan` can refresh them. That's
# granted via a Workspace admin role on the SA, not via TF — see
# terraform-plan-pr-commenter.tf.
resource "google_cloud_identity_group_membership" "ci_cd_sa_data_access_group_manager" {
  for_each = local.all_data_access_group_resource_names

  group = each.value

  preferred_member_key {
    id = "cloud-build-ci-cd@${var.project_id}.iam.gserviceaccount.com"
  }

  roles {
    name = "MEMBER"
  }

  roles {
    name = "MANAGER"
  }
}
