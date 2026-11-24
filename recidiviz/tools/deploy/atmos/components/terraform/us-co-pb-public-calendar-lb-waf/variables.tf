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

variable "project_id" {
  description = "The GCP project to deploy the load balancer and WAF into"
  type        = string
}

variable "managed_ssl_certificate_domains" {
  description = "Domains that should have Google-managed SSL certs in the load balancer"
  type        = list(string)
}

variable "min_tls_version" {
  description = "Minimum TLS version for the HTTPS frontend (e.g. TLS_1_2). When set, a RESTRICTED-profile SSL policy is created and attached to the load balancer; when null, the frontend uses GCP's default SSL policy, which accepts TLS 1.0."
  type        = string
  default     = null
}
