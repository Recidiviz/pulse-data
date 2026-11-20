# Taken from: https://runs-on.com/guides/building-custom-ami-with-packer/
packer {
  required_plugins {
    amazon = {
      source  = "github.com/hashicorp/amazon"
      version = "~> 1"
    }
  }
}

# This is the subnet to deploy the Packer building EC2 instances to
# Use any subnet from our AWS account
variable "subnet_id" {
  type = string
}

variable "region" {
  type = string
  # Our RunsOn stack runs in us-east-2. To serve more regions, add them to
  # ami_copy_regions.
  default = "us-east-2"
}

variable "ami_copy_regions" {
  type = list(string)
  # Regions to copy the built AMIs to, under the same name, so RunsOn stacks
  # deployed there can find them. Must not include var.region.
  default = []
}

variable "image_name_prefix" {
  type = string
  # Prefix for the AMI names, will be suffixed with architecture and timestamp
  default = "python311-postgres18-runs-on"
}

variable "timestamp" {
  type = string
  # Timestamp for the AMI names. If not provided, will be auto-generated.
  default = ""
}

variable "helper_script_folder" {
  type    = string
  default = "/imagegeneration/helpers"
}

locals {
  # Use provided timestamp or generate a new one
  ami_timestamp = var.timestamp != "" ? var.timestamp : formatdate("YYYY-MM-DD-hhmmss", timestamp())
}


data "amazon-ami" "runs-on-ami-x64" {
  filters = {
    name                = "runs-on-v2.2-ubuntu24-stepsecurity-x64-*"
    root-device-type    = "ebs"
    virtualization-type = "hvm"
  }

  most_recent = true
  # Runs-On owns the AMIs, so we use the owner ID to filter
  #https://runs-on.com/guides/building-custom-ami-with-packer/
  owners = ["135269210855"]  # RunsOn account
  region      = "${var.region}"
}


data "amazon-ami" "runs-on-ami-arm64" {
  filters = {
    name                = "runs-on-v2.2-ubuntu24-stepsecurity-arm64-*"
    root-device-type    = "ebs"
    virtualization-type = "hvm"
  }
  most_recent = true
  owners = ["135269210855"] # RunsOn account
  region      = "${var.region}"
}



source "amazon-ebs" "build-x64" {
  ami_name       = "x64-${var.image_name_prefix}-${local.ami_timestamp}"
  instance_type  = "m7i.xlarge"
  region         = "${var.region}"
  ami_regions    = var.ami_copy_regions
  source_ami     = "${data.amazon-ami.runs-on-ami-x64.id}"
  ssh_username   = "ubuntu"
  subnet_id      = "${var.subnet_id}"
  # The RunsOn VPC subnets do not auto-assign public IPs, and Packer connects
  # over SSH from outside the VPC.
  associate_public_ip_address = true
  # Restricts the temporary security group's SSH rule to the public IP of the
  # machine running Packer; the default is 0.0.0.0/0.
  temporary_security_group_source_public_ip = true
  user_data_file = "${path.root}/../scripts/build/user_data.sh"
  # Require IMDSv2 (session tokens) on the temporary build instance.
  # The provisioners don't call the metadata endpoint or run containers, so a
  # hop limit of 1 is enough.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  # Instances launched from the resulting AMI default to IMDSv2 only
  imds_support = "v2.0"
  run_tags = {
    Name = "packer-ami-build"
  }
}



source "amazon-ebs" "build-arm64" {
  ami_name       = "arm64-${var.image_name_prefix}-${local.ami_timestamp}"
  instance_type  = "m7g.xlarge"
  region         = "${var.region}"
  ami_regions    = var.ami_copy_regions
  source_ami     = "${data.amazon-ami.runs-on-ami-arm64.id}"
  ssh_username   = "ubuntu"
  subnet_id      = "${var.subnet_id}"
  # The RunsOn VPC subnets do not auto-assign public IPs, and Packer connects
  # over SSH from outside the VPC.
  associate_public_ip_address = true
  # Restricts the temporary security group's SSH rule to the public IP of the
  # machine running Packer; the default is 0.0.0.0/0.
  temporary_security_group_source_public_ip = true
  user_data_file = "${path.root}/../scripts/build/user_data.sh"
  # Require IMDSv2 (session tokens) on the temporary build instance.
  # The provisioners don't call the metadata endpoint or run containers, so a
  # hop limit of 1 is enough.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  # Instances launched from the resulting AMI default to IMDSv2 only
  imds_support = "v2.0"
  run_tags = {
    Name = "packer-ami-build"
  }
}

build {
  sources = ["source.amazon-ebs.build-x64", "source.amazon-ebs.build-arm64"]
  provisioner "file" {
    destination = "${var.helper_script_folder}"
    source      = "${path.root}/../scripts/helpers"
  }

  provisioner "shell" {
    environment_vars = ["HELPER_SCRIPTS=${var.helper_script_folder}","DEBIAN_FRONTEND=noninteractive"]
    script = "${path.root}/../scripts/build/provision.sh"
  }

  post-processor "manifest" {
    output = "python311-postgres-18-build-manifest.json"
    strip_path = true
  }
}
