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

output "namespace" {
  description = "Kubernetes namespace Airflow pods run in."
  value       = kubernetes_namespace_v1.airflow_workloads.metadata[0].name
}

output "kubernetes_service_account_name" {
  description = "Kubernetes service account Airflow pods run as."
  value       = kubernetes_service_account_v1.airflow_workloads.metadata[0].name
}

output "workload_service_account_email" {
  description = "Google service account Airflow pods act as through Workload Identity."
  value       = google_service_account.airflow_workloads.email
}
