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

output "cluster_name" {
  description = "Name of the GKE cluster."
  value       = module.cluster.name
}

output "region" {
  description = "Region the cluster is deployed to."
  value       = module.cluster.region
}

output "kubernetes_dns_endpoint" {
  description = "DNS endpoint of the cluster's control plane, the only endpoint it serves."
  value       = module.cluster.endpoint_dns
}

output "node_service_account_email" {
  description = "Service account the cluster's nodes run as."
  value       = google_service_account.nodes.email
}

output "workloads_node_pool_name" {
  description = "Name of the node pool Airflow pods run on."
  value       = local.workloads_node_pool_name
}

output "workloads_node_selector_key" {
  description = "Node label and taint key that Airflow pods must select and tolerate, with value \"true\"."
  value       = local.workloads_node_key
}
