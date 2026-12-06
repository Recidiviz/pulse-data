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
  type        = string
  description = "GCP project the cluster is created in."
}

variable "region" {
  type        = string
  description = "Region of the regional cluster and its subnet."
  default     = "us-central1"
}

variable "zones" {
  type        = list(string)
  description = "Zones the node pools may place nodes in."
  default     = ["us-central1-a", "us-central1-b", "us-central1-c"]
}

variable "network" {
  type        = string
  description = "Name of the existing VPC the cluster's subnet is created in. Must be the VPC whose Cloud NAT addresses state partners allowlist."
  default     = "default"
}

variable "nodes_ip_cidr_range" {
  type        = string
  description = "Primary range of the cluster subnet, used for node IPs. Must not overlap any range in the VPC and must sit outside 10.128.0.0/9, which an auto mode VPC reserves."
  default     = "10.60.0.0/22"
}

variable "services_ip_cidr_range" {
  type        = string
  description = "Secondary range for Kubernetes Service IPs."
  default     = "10.60.4.0/22"
}

variable "pods_ip_cidr_range" {
  type        = string
  description = "Secondary range for pod IPs. Each node takes a /24, so a /16 allows 256 nodes."
  default     = "10.64.0.0/16"
}

variable "workloads_machine_type" {
  type        = string
  description = "Machine type of the workloads node pool. The default fits about 30 raw data import pods (1 vCPU, up to 1.75 GiB each) per node."
  default     = "c4-highcpu-32"
}

variable "workloads_total_min_node_count" {
  type        = number
  description = "Nodes the workloads pool keeps running when idle, so the first pods of a burst start without waiting for a node."
  default     = 1
}

variable "workloads_total_max_node_count" {
  type        = number
  description = "Upper bound on workloads pool nodes across all zones. Bounds both spend and how many pods a burst can run at once."
  default     = 8
}

variable "appengine_repository_location" {
  type        = string
  description = "Location of the appengine Artifact Registry repository the entrypoint image is pulled from."
  default     = "us"
}
