variable "project_id" {
  type        = string
  description = "Project we are provisioning to"
}

variable "region" {
  type        = string
  description = "Region we are provisioning to"
}

variable "zone" {
  type        = string
  description = "Zone we are provisioning to"
}

variable "state_code" {
  type        = string
  description = "State we are provisioning for"
}

variable "sftp_bucket_name" {
  type        = string
  description = "GCS bucket that is used to back the SFTPGo server"
}

variable "kubernetes_dns_endpoint" {
  type        = string
  description = "DNS endpoint of the K8s control plane to connect to"
}

variable "config_file" {
  type        = string
  description = "Path to SOPS-encrypted YAML file containing secrets and configuration (e.g., secrets.ingest-project.enc.yaml)"
}

variable "sftpgo_virtual_folders" {
  type = list(object({
    name        = string
    bucket      = string
    mount_path  = string
    permissions = list(string)
  }))
  description = "Virtual folders to mount as additional GCS buckets in the SFTP user space. Permissions is a list of SFTPGo permissions (e.g., ['list', 'download'] for read-only, ['upload', 'overwrite', 'create_dirs'] for write, or ['*'] for all). Permissions that imply object creation (upload/overwrite) grant the backing service account objectCreator, and permissions that imply deletion (delete/rename, since a GCS move is a copy + delete) grant objectUser."
  default     = []
}

variable "limit_sftp_algorithms" {
  type        = bool
  description = "Whether the SFTP server only accepts the key exchange, cipher and MAC algorithms in local.sftpd_limited_algorithms. Set to false in a stack to return that state's server to SFTPGo's defaults if its client cannot connect."
  default     = true
}
