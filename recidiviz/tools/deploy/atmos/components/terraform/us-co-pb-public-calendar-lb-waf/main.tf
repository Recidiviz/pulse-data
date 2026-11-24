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

resource "google_project_service" "compute" {
  project            = var.project_id
  service            = "compute.googleapis.com"
  disable_on_destroy = false
}

resource "google_project_service" "certificatemanager" {
  project            = var.project_id
  service            = "certificatemanager.googleapis.com"
  disable_on_destroy = false
}


resource "google_compute_global_network_endpoint" "us-co-pb-public-calendar-endpoint" {
  global_network_endpoint_group = google_compute_global_network_endpoint_group.us-co-pb-public-calendar-neg.name
  fqdn                          = var.project_id == "us-co-pb-public-calendar-prod" ? "us-co-pb-public-calendar-prod.web.app" : "us-co-pb-public-calendar-stg.web.app"
  port                          = 443
}

resource "google_compute_global_network_endpoint_group" "us-co-pb-public-calendar-neg" {
  depends_on = [google_project_service.compute]

  name                  = "us-co-pb-public-calendar-neg"
  project               = var.project_id
  default_port          = 443
  network_endpoint_type = "INTERNET_FQDN_PORT"
}

# GovRAMP AC-17(2): without an SSL policy the HTTPS frontend uses GCP's default,
# which accepts TLS 1.0/1.1 handshakes.
resource "google_compute_ssl_policy" "restricted" {
  count      = var.min_tls_version == null ? 0 : 1
  depends_on = [google_project_service.compute]

  name            = "restricted-ssl-policy"
  project         = var.project_id
  profile         = "RESTRICTED"
  min_tls_version = var.min_tls_version
}

module "load_balancer" {
  source     = "../vendor/lb-http"
  depends_on = [google_project_service.compute]

  name    = "us-co-pb-public-calendar-lb"
  project = var.project_id

  backends = {
    default = {
      groups = [
        {
          group = google_compute_global_network_endpoint_group.us-co-pb-public-calendar-neg.id
        }
      ]

      enable_cdn      = false
      protocol        = "HTTPS"
      security_policy = google_compute_security_policy.us-co-pb-public-calendar-waf-policy.id

      custom_request_headers = [
        "Host: ${google_compute_global_network_endpoint.us-co-pb-public-calendar-endpoint.fqdn}"
      ]

      log_config = {
        enable      = true
        sample_rate = 1.0
      }

    }
  }

  ssl                             = true
  ssl_policy                      = var.min_tls_version == null ? null : google_compute_ssl_policy.restricted[0].self_link
  managed_ssl_certificate_domains = var.managed_ssl_certificate_domains
  https_redirect                  = true
  random_certificate_suffix       = true
}

# The CDOC subdomain isn't named yet (CO-799), so no environment creates this
# authorization. CO-1015's follow-up PR sets the domain and creates it in
# production only.
resource "google_certificate_manager_dns_authorization" "default" {
  name        = "us-co-pb-public-calendar-dnsauth"
  description = "The CO DNS Auth"
  count       = 0
  domain      = ""
  depends_on  = [google_project_service.certificatemanager]
}
