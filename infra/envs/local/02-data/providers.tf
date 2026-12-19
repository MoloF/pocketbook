# The first layer made the cluster and left its kubeconfig and its names in
# its state. Reading them here fails the plan while that layer is not
# applied, and the manifests below need its operators' CRDs to plan at all.
data "terraform_remote_state" "platform" {
  backend = "local"

  config = {
    path = "${path.root}/../01-platform/terraform.tfstate"
  }
}

provider "kubernetes" {
  config_path = data.terraform_remote_state.platform.outputs.kubeconfig_path
}

provider "helm" {
  kubernetes = {
    config_path = data.terraform_remote_state.platform.outputs.kubeconfig_path
  }
}
