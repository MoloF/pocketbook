# The oldest versions the module was written and run against. The layer that
# calls the module pins the exact ones.
terraform {
  required_version = ">= 1.17.3"

  required_providers {
    kind = {
      source  = "tehcyx/kind"
      version = ">= 0.13.0"
    }
  }
}
