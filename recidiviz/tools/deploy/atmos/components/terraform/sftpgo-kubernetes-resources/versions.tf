terraform {
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "2.5.3"
    }

    google = {
      source  = "hashicorp/google"
      version = "8.12.0"
    }

    google-beta = {
      source  = "hashicorp/google-beta"
      version = "8.12.0"
    }

    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "2.38.0"
    }

    helm = {
      source  = "hashicorp/helm"
      version = "3.3.0"
    }

    sftpgo = {
      source  = "drakkan/sftpgo"
      version = "0.0.29"
    }

    sops = {
      source  = "carlpett/sops"
      version = "1.4.1"
    }
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}
