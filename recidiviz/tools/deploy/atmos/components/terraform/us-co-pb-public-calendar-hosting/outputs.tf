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

output "hosting_site_default_url" {
  description = "The default URL of the Hosting site"
  value       = google_firebase_hosting_site.default.default_url
}

output "preview_deploy_service_account_email" {
  description = "The email of the staging service account that deploys PR preview channels, or null outside staging"
  value       = one(google_service_account.preview_deploy[*].email)
}
