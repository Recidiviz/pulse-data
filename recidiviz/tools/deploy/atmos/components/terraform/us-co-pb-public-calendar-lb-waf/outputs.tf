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

output "external_ip" {
  description = "The external IPv4 assigned to the load balancer"
  value       = module.load_balancer.external_ip
}

output "waf_policy_id" {
  description = "The ID of the WAF security policy"
  value       = google_compute_security_policy.us-co-pb-public-calendar-waf-policy.id
}

output "backend_services" {
  description = "The backend service resources"
  value       = module.load_balancer.backend_services
  sensitive   = true
}
