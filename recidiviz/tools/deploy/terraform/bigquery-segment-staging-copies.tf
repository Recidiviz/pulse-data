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

# Copies production Segment datasets into recidiviz-staging every day.
#
# Segment loads every source into recidiviz-123, and a view that reads a Segment
# dataset names it the same way in both projects. So recidiviz-staging needs a
# copy of each production Segment dataset its views read, or the staging view
# deploy fails. Older copies, such as public_pathways_production_segment_metrics,
# were created by hand and aren't managed here yet.
#
# The staging datasets aren't declared here. Their tables come from the copy,
# not from the source-table framework, so like other externally managed datasets
# they're created by hand (see GenerateTerraformManagedBigqueryDatasetsTest).
#
# Each copy runs as the bigquery-scheduled-queries service account in
# recidiviz-staging, and the recidiviz-123 apply grants that account read access
# to each source dataset. Until recidiviz-123 has applied that grant, the copy
# fails and staging keeps its last copy.
#
# To copy a new Segment dataset into recidiviz-staging:
#
# 1. Wait for Segment to create the dataset in recidiviz-123 on the first
#    production event. The read grant below fails to apply until it exists.
# 2. Create a dataset with the same name in recidiviz-staging by hand, in
#    location US. Terraform can't manage it, because the dataset is registered
#    as a source table in step 4.
# 3. Add the dataset name to segment_datasets_copied_to_staging. The copy
#    starts working once the recidiviz-123 deploy applies the read grant.
# 4. Once staging has the copied tables, register the dataset in pulse-data so
#    views can read it.

locals {
  # Production Segment datasets that recidiviz-staging keeps a daily copy of.
  segment_datasets_copied_to_staging = toset([
    "us_co_pb_public_calendar_production",
  ])

  segment_staging_copy_destinations = (
    var.project_id == "recidiviz-staging" ? local.segment_datasets_copied_to_staging : toset([])
  )
  segment_staging_copy_sources = (
    var.project_id == "recidiviz-123" ? local.segment_datasets_copied_to_staging : toset([])
  )
}

resource "google_bigquery_data_transfer_config" "segment_staging_copy" {
  for_each     = local.segment_staging_copy_destinations
  display_name = "Copy `${each.key}` from production"
  # Lowercase to match the location GCP reports for an existing copy job. The
  # provider compares the value case-sensitively and replaces the job on any
  # difference, so "US" would delete and recreate an imported job.
  location               = "us"
  data_source_id         = "cross_region_copy"
  schedule               = "every 24 hours"
  service_account_name   = google_service_account.bigquery_scheduled_queries.email
  destination_dataset_id = each.key

  params = {
    source_project_id = "recidiviz-123"
    source_dataset_id = each.key
    # Matches the hand-made public_pathways_production_segment_metrics copy.
    overwrite_destination_table = "false"
  }
}

resource "google_bigquery_dataset_iam_member" "segment_staging_copy_source_reader" {
  for_each   = local.segment_staging_copy_sources
  project    = var.project_id
  dataset_id = each.key
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:bigquery-scheduled-queries@recidiviz-staging.iam.gserviceaccount.com"
}

# The copy job for us_co_pb_public_calendar_production was created by hand on
# 2026-12-08. This block adopts it; remove it once recidiviz-staging has applied
# it.
import {
  for_each = var.project_id == "recidiviz-staging" ? {
    us_co_pb_public_calendar_production = "projects/984160736970/locations/us/transferConfigs/6b19dd22-0000-2304-89f8-d43a2cdb0737"
  } : {}
  to = google_bigquery_data_transfer_config.segment_staging_copy[each.key]
  id = each.value
}
