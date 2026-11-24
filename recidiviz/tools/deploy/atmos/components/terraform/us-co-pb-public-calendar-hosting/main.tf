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

resource "google_project_service" "firebase" {
  project            = var.project_id
  service            = "firebase.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "firebasehosting" {
  project            = var.project_id
  service            = "firebasehosting.googleapis.com"
  disable_on_destroy = false
}

resource "google_firebase_project" "default" {
  provider   = google-beta
  project    = var.project_id
  depends_on = [google_project_service.firebase]
}

# The default Hosting site, whose ID is the project ID. recidiviz-dashboards'
# .firebaserc deploys to it as the live target, and the app's deploys own its
# releases, channels and config. Firebase can't delete a default site, so this
# resource adopts the existing site by import.
resource "google_firebase_hosting_site" "default" {
  provider = google-beta
  project  = var.project_id
  site_id  = var.project_id

  depends_on = [
    google_firebase_project.default,
    google_project_service.firebasehosting,
  ]
}

# PR previews deploy from recidiviz-dashboards' GitHub Actions to the staging
# project only. Production has no CI identity, and its deploys stay manual.
resource "google_project_service" "iam" {
  count              = var.project_id == "us-co-pb-public-calendar-stg" ? 1 : 0
  project            = var.project_id
  service            = "iam.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "iamcredentials" {
  count              = var.project_id == "us-co-pb-public-calendar-stg" ? 1 : 0
  project            = var.project_id
  service            = "iamcredentials.googleapis.com"
  disable_on_destroy = false
}

resource "google_service_account" "preview_deploy" {
  count        = var.project_id == "us-co-pb-public-calendar-stg" ? 1 : 0
  project      = var.project_id
  account_id   = "hosting-preview-deploy"
  display_name = "Public calendar preview deploys"
  description  = "Deploys PR preview channels from recidiviz-dashboards GitHub Actions"
  depends_on   = [google_project_service.iam]
}

# Firebase Hosting Admin is the smallest predefined role that can create a
# channel and deploy a version to it. The preview workflow also deletes the
# channel when the PR closes.
resource "google_project_iam_member" "preview_deploy_hosting_admin" {
  count   = var.project_id == "us-co-pb-public-calendar-stg" ? 1 : 0
  project = var.project_id
  role    = "roles/firebasehosting.admin"
  member  = "serviceAccount:${google_service_account.preview_deploy[0].email}"
}

# Only workflows in the Recidiviz/recidiviz-dashboards repository may
# impersonate the account through the GitHub pool in recidiviz-dashboard-staging.
resource "google_service_account_iam_member" "preview_deploy_github" {
  count              = var.project_id == "us-co-pb-public-calendar-stg" ? 1 : 0
  service_account_id = google_service_account.preview_deploy[0].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/projects/626425930051/locations/global/workloadIdentityPools/github/attribute.repository/Recidiviz/recidiviz-dashboards"
}
