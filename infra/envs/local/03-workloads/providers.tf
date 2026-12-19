# The first layer made the cluster, the second the data and what watches
# it: their states name the kubeconfig, the namespaces and the addresses
# this layer connects the services to.
data "terraform_remote_state" "platform" {
  backend = "local"

  config = {
    path = "${path.root}/../01-platform/terraform.tfstate"
  }
}

data "terraform_remote_state" "data" {
  backend = "local"

  config = {
    path = "${path.root}/../02-data/terraform.tfstate"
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
