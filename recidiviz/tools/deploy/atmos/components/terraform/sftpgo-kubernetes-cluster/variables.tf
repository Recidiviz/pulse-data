variable "project_id" {
  description = "Project to deploy the runner cluster to"
  type        = string
}

variable "region" {
  description = "Region to deploy to"
  type        = string
  default     = "us-central1"
}

variable "zones" {
  description = "Zones to run in"
  type        = set(string)
  default     = ["us-central1-b"]
}

variable "pagerduty_forwarder_topic" {
  description = "Pub/Sub topic of the shared PagerDuty Alert Forwarder. The node CPU alert publishes here."
  type        = string
  default     = "projects/recidiviz-123/topics/cloud-monitoring-alerts-to-forward"
}
