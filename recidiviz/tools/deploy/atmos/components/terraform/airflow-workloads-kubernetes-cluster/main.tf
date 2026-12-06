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

locals {
  cluster_name             = "airflow-workloads"
  pods_range_name          = "airflow-workloads-pods"
  services_range_name      = "airflow-workloads-services"
  system_node_pool_name    = "system"
  workloads_node_pool_name = "workloads"
  # Must match AIRFLOW_WORKLOADS_NODE_KEY in
  # recidiviz/airflow/dags/utils/airflow_workloads_cluster.py.
  workloads_node_key = "recidiviz.org/airflow-workloads"
}

resource "google_compute_subnetwork" "airflow_workloads" {
  project                  = var.project_id
  name                     = "airflow-workloads"
  region                   = var.region
  network                  = var.network
  ip_cidr_range            = var.nodes_ip_cidr_range
  private_ip_google_access = true

  secondary_ip_range {
    range_name    = local.pods_range_name
    ip_cidr_range = var.pods_ip_cidr_range
  }

  secondary_ip_range {
    range_name    = local.services_range_name
    ip_cidr_range = var.services_ip_cidr_range
  }

  log_config {
    aggregation_interval = "INTERVAL_5_SEC"
    flow_sampling        = 0.5
    metadata             = "INCLUDE_ALL_METADATA"
  }
}

resource "google_service_account" "nodes" {
  project      = var.project_id
  account_id   = "airflow-workloads-nodes"
  display_name = "Node service account for the airflow-workloads GKE cluster"
}

resource "google_project_iam_member" "nodes_default_node_role" {
  project = var.project_id
  role    = "roles/container.defaultNodeServiceAccount"
  member  = google_service_account.nodes.member
}

resource "google_artifact_registry_repository_iam_member" "nodes_appengine_reader" {
  project    = var.project_id
  location   = var.appengine_repository_location
  repository = "appengine"
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.nodes.member
}

# Image streaming (enable_gcfs below) needs this API.
resource "google_project_service" "container_file_system" {
  project            = var.project_id
  service            = "containerfilesystem.googleapis.com"
  disable_on_destroy = false
}

module "cluster" {
  source = "../vendor/gke-private-cluster"

  project_id         = var.project_id
  name               = local.cluster_name
  regional           = true
  region             = var.region
  zones              = var.zones
  network            = var.network
  network_project_id = var.project_id
  subnetwork         = google_compute_subnetwork.airflow_workloads.name
  ip_range_pods      = local.pods_range_name
  ip_range_services  = local.services_range_name

  release_channel     = "REGULAR"
  deletion_protection = true
  datapath_provider   = "ADVANCED_DATAPATH"

  # Nodes have no external IPs, so pod egress leaves through the VPC's Cloud NAT
  # and keeps the source addresses state partners allowlist.
  enable_private_nodes = true

  # The control plane is reachable only through its DNS endpoint, which
  # authorizes callers with IAM. Composer workers outside this VPC (Composer 3
  # runs them in a Google-owned project) and laptops running Atmos reach it the
  # same way, with no authorized-network list. enable_private_endpoint keeps
  # the IP endpoint internal if someone later turns the IP endpoints back on.
  dns_allow_external_traffic = true
  ip_endpoints_enabled       = false
  enable_private_endpoint    = true

  create_service_account   = false
  service_account          = google_service_account.nodes.email
  remove_default_node_pool = true
  enable_shielded_nodes    = true

  logging_enabled_components           = ["SYSTEM_COMPONENTS", "WORKLOADS"]
  monitoring_enabled_components        = ["SYSTEM_COMPONENTS", "POD"]
  monitoring_enable_managed_prometheus = true

  # Node auto-provisioning stays off: capacity comes only from the node pools
  # below. The profile still applies and removes idle workloads nodes quickly.
  cluster_autoscaling = {
    enabled             = false
    autoscaling_profile = "OPTIMIZE_UTILIZATION"
    gpu_resources       = []
    auto_repair         = true
    auto_upgrade        = true
  }

  # Airflow runs bare pods, which a node upgrade evicts and nothing restarts,
  # so upgrades are confined to weekend daytime (08:00-16:00 Pacific standard
  # time), when the fewest DAGs run.
  maintenance_start_time = "2026-01-03T16:00:00Z"
  maintenance_end_time   = "2026-01-04T00:00:00Z"
  maintenance_recurrence = "FREQ=WEEKLY;BYDAY=SA,SU"

  node_pools = [
    {
      name               = local.system_node_pool_name
      machine_type       = "e2-standard-4"
      autoscaling        = true
      total_min_count    = 2
      total_max_count    = 4
      location_policy    = "BALANCED"
      disk_type          = "pd-balanced"
      disk_size_gb       = 50
      image_type         = "COS_CONTAINERD"
      enable_secure_boot = true
    },
    {
      name               = local.workloads_node_pool_name
      machine_type       = var.workloads_machine_type
      autoscaling        = true
      total_min_count    = var.workloads_total_min_node_count
      total_max_count    = var.workloads_total_max_node_count
      location_policy    = "ANY"
      disk_type          = "hyperdisk-balanced"
      disk_size_gb       = 100
      image_type         = "COS_CONTAINERD"
      enable_gcfs        = true
      enable_secure_boot = true
      spot               = false
    },
  ]

  node_pools_labels = {
    (local.workloads_node_pool_name) = {
      (local.workloads_node_key) = "true"
    }
  }

  node_pools_taints = {
    (local.workloads_node_pool_name) = [
      {
        key    = local.workloads_node_key
        value  = "true"
        effect = "NO_SCHEDULE"
      },
    ]
  }

  depends_on = [
    google_project_iam_member.nodes_default_node_role,
    google_project_service.container_file_system,
  ]
}
