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
# Cloud Composer encrypts an environment with the key named in its
# encryption_config; cloud-composer.tf names this key when staging moves to
# Composer 3 (Recidiviz/zenhub-tasks#2607). Composer only accepts a key at
# creation time and only from the environment's own region, so the key lives in
# us-central1 beside orchestration-v2. Keyed by project id so every block below,
# including the imports, is empty in production until it migrates into the CJIS
# folder (Recidiviz/zenhub-tasks#2335).
locals {
  composer_cmek_projects = toset(var.project_id == "recidiviz-staging" ? [var.project_id] : [])
  composer_cmek_region   = var.us_central_region

  # Composer builds an environment out of GKE, Artifact Registry, Pub/Sub,
  # Compute Engine disks, and a Cloud Storage bucket, each of which attaches
  # the key through its own service agent.
  composer_cmek_agent_domains = var.project_id == "recidiviz-staging" ? toset([
    "cloudcomposer-accounts",
    "gcp-sa-artifactregistry",
    "container-engine-robot",
    "gcp-sa-pubsub",
    "compute-system",
    "gs-project-accounts",
  ]) : toset([])
}

resource "google_kms_key_ring" "composer_cmek" {
  for_each = local.composer_cmek_projects
  project  = local.cmek_project_id
  name     = "composer-cmek"
  location = local.composer_cmek_region
}

resource "google_kms_crypto_key" "composer_cmek" {
  for_each        = local.composer_cmek_projects
  name            = "${each.key}-composer"
  key_ring        = google_kms_key_ring.composer_cmek[each.key].id
  rotation_period = "7776000s" # 90 days

  lifecycle {
    prevent_destroy = true
  }
}

# The key ring and key already exist in the CMEK project; the registry adopts
# them.
# TODO(Recidiviz/zenhub-tasks#2607): remove these import blocks once the staging
# deploy has applied them.
import {
  for_each = local.composer_cmek_projects
  to       = google_kms_key_ring.composer_cmek[each.key]
  id       = "projects/${local.cmek_project_id}/locations/${local.composer_cmek_region}/keyRings/composer-cmek"
}

import {
  for_each = local.composer_cmek_projects
  to       = google_kms_crypto_key.composer_cmek[each.key]
  id       = "projects/${local.cmek_project_id}/locations/${local.composer_cmek_region}/keyRings/composer-cmek/cryptoKeys/${each.key}-composer"
}

resource "google_kms_crypto_key_iam_member" "composer_cmek_user" {
  for_each      = local.composer_cmek_agent_domains
  crypto_key_id = google_kms_crypto_key.composer_cmek[var.project_id].id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:service-${data.google_project.current.number}@${each.key}.iam.gserviceaccount.com"
}
