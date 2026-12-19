# First layer of the full stand: the platform the other layers are installed
# into. The cluster, its namespaces with their budgets, and the operators of
# Kafka and PostgreSQL with their custom resource definitions, which the
# manifests of the next layer need before Terraform can plan them.

locals {
  # The node port behind each port of the host. Services of the later layers
  # take these numbers through the outputs of this one.
  node_ports = {
    web_proxy    = 30800
    keycloak     = 30080
    grafana      = 30300
    prometheus   = 30090
    alertmanager = 30093
    postgres     = 30432
  }

  # The namespaces, their budgets and the resources of the operators are
  # rows of the table of the stand.
  stand = yamldecode(file("${path.module}/../../../stand.yaml"))
}

module "cluster" {
  source = "../../../modules/cluster"

  name              = var.cluster_name
  node_image_tag    = var.node_image_tag
  node_image_digest = var.node_image_digest

  port_mappings = {
    for name, host_port in var.host_ports : name => {
      host_port = host_port
      node_port = local.node_ports[name]
    }
  }

  # Next to this configuration and not in the home directory: the kubeconfig
  # of the owner stays as it is. git does not track the file.
  kubeconfig_path = abspath("${path.root}/kubeconfig")
}

module "namespace" {
  source   = "../../../modules/namespace"
  for_each = local.stand.namespaces

  name          = each.key
  quota         = each.value.quota
  container_max = each.value.container_max
}
