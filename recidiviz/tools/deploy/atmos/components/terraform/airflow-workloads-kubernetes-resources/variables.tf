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
  description = "GCP project that holds the airflow-workloads cluster."
}

variable "kubernetes_dns_endpoint" {
  type        = string
  description = "DNS endpoint of the cluster's control plane, from the airflow-workloads-kubernetes-cluster component."
}

variable "protection_tag_value_id" {
  type        = string
  description = "Tag value (tagValues/<id>) of the organization's protection/managed-data tag, which ApplyDatasetProtectionTagsEntrypoint binds to BigQuery datasets."
  default     = "tagValues/281481200938210"
}
