# The oldest versions the module was written and run against. The layer that
# calls the module pins the exact ones.
terraform {
  required_version = ">= 1.17.3"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = ">= 3.6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.9.1"
    }
  }
}
