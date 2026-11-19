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

resource "google_project_service" "artifact_registry_api" {
  service = "artifactregistry.googleapis.com"

  disable_dependent_services = true
  disable_on_destroy         = true
}

locals {
  config = yamldecode(file("config/artifact_registry_repositories.yaml"))
}

resource "google_artifact_registry_repository" "repositories" {
  provider               = google-beta
  for_each               = local.config.repositories
  location               = each.value.location
  repository_id          = each.value.repository_id
  description            = each.value.description
  format                 = each.value.format
  cleanup_policy_dry_run = each.value.cleanup_policy_dry_run

  # Evict stale per-branch BuildKit cache tags to avoid a ballooning cache
  cleanup_policies {
    id     = "delete-old-release-cache-tags"
    action = "DELETE"
    condition {
      tag_state    = "TAGGED"
      tag_prefixes = ["cache-releases-"]
      older_than   = "${60 * 24 * 60 * 60}s"
    }
  }

  # Delete image versions older than the repository's max_image_age_days (see #12137)
  cleanup_policies {
    id     = "delete-old-images"
    action = "DELETE"
    condition {
      older_than = "${each.value.max_image_age_days * 24 * 60 * 60}s"
    }
  }

  # Safety net: always keep the keep_count most recent versions per image path. A
  # keep_count of 0 turns the safety net off, so every version older than
  # max_image_age_days is deleted.
  dynamic "cleanup_policies" {
    for_each = each.value.keep_count > 0 ? [each.value.keep_count] : []
    content {
      id     = "keep-minimum-versions"
      action = "KEEP"
      most_recent_versions {
        keep_count = cleanup_policies.value
      }
    }
  }

  depends_on = [
    google_project_service.artifact_registry_api
  ]
}


moved {
  from = google_artifact_registry_repository.case_triage_pathways
  to   = google_artifact_registry_repository.repositories["case_triage_pathways"]
}
