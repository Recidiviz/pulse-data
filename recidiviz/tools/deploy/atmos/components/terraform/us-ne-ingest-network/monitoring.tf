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

# CPU alert for the VMs in this project, which today is only the VPN jump box.
# It pages through the shared PagerDuty Alert Forwarder in recidiviz-123. This
# project's monitoring notification service agent needs roles/pubsub.publisher
# on that topic, which apps/pagerduty-alert-forwarder grants, so apply this
# component first: the service agent appears when the channel is created.

resource "google_monitoring_notification_channel" "pagerduty_forwarder" {
  project      = var.project_id
  display_name = "PagerDuty Alert Forwarder"
  type         = "pubsub"
  labels = {
    topic = var.pagerduty_forwarder_topic
  }
}

resource "google_monitoring_alert_policy" "gce_high_cpu_utilization" {
  project      = var.project_id
  display_name = "GCE: High CPU Utilization"
  combiner     = "OR"
  severity     = "WARNING"

  documentation {
    content   = "A Compute Engine VM in ${var.project_id} has averaged over 90% CPU for 15 minutes. The VPN jump box should be close to idle, since it only carries the SSH tunnel for the nightly SQL Server export, so sustained load points to a stuck export, a runaway process, or unexpected use. Check the VM's processes over IAP SSH and the us-ne-export-sql-server-raw-data-to-gcs job logs."
    mime_type = "text/markdown"
  }

  conditions {
    display_name = "GCE: High CPU Utilization"

    condition_threshold {
      filter          = "resource.type = \"gce_instance\" AND metric.type = \"compute.googleapis.com/instance/cpu/utilization\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0.9
      duration        = "900s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MEAN"
      }

      trigger {
        count = 1
      }
    }
  }

  notification_channels = [google_monitoring_notification_channel.pagerduty_forwarder.id]

  alert_strategy {
    auto_close = "86400s"
  }
}
