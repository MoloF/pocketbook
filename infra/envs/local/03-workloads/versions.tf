# Exact versions. Terraform is the one make installs into ./bin
# (TERRAFORM_VERSION in the Makefile); the checksums of the providers for
# macOS and Linux are recorded in .terraform.lock.hcl.
#
# There is no backend block: the state is a local file in this directory, and
# git does not track it. It holds the passwords of the stand.
terraform {
  required_version = "1.17.3"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "3.6.0"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "3.3.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}
