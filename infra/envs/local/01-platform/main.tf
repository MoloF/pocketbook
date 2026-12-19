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

  # The budget of a namespace is the sum of the requests and limits of the
  # pods the stand puts there, with room for one more of its largest pod
  # while a Deployment rolls; no container may state more than the largest
  # container there. In comments: CPU and memory, requests/limits.
  namespaces = {
    # Strimzi 100m/500m, 384/384Mi; CloudNativePG 50m/250m, 128/256Mi.
    operators = {
      quota         = { requests_cpu = "500m", requests_memory = "1Gi", limits_cpu = "2", limits_memory = "1536Mi" }
      container_max = { cpu = "500m", memory = "384Mi" }
    }
    # Kafka 500m/2, 1Gi/1536Mi; its entity operator 100m/500m, 512/768Mi;
    # PostgreSQL 500m/2, 768Mi/1Gi; PgBouncer 50m/500m, 32/64Mi; Redis
    # 50m/250m, 96/128Mi; Keycloak 250m/1, 768Mi/1Gi.
    data = {
      quota         = { requests_cpu = "2", requests_memory = "4Gi", limits_cpu = "8", limits_memory = "6Gi" }
      container_max = { cpu = "2", memory = "1536Mi" }
    }
    # Prometheus with its operator 300m/1200m, 576/1152Mi; Alertmanager and
    # kube-state-metrics 20m/100m, 64/128Mi each; Grafana 100m/500m,
    # 192/256Mi; Loki, Tempo and Pyroscope 100m/500m, 256/512Mi each; the
    # Collector 200m/1, 256/512Mi.
    observability = {
      quota         = { requests_cpu = "1500m", requests_memory = "3Gi", limits_cpu = "6", limits_memory = "5Gi" }
      container_max = { cpu = "1200m", memory = "1152Mi" }
    }
    # wallet-service at 4 replicas 250m/1, 160/320Mi each; BFF 250m/1,
    # 128/256Mi; line-service, realtime-service, settlement-service and
    # player-service 100m/500m, 80/160Mi each; feed-simulator 100m/500m,
    # 64/128Mi; the site 250m/1, 384/768Mi; web-proxy 50m/250m, 32/64Mi; the
    # k6 job 1/2, 256/512Mi.
    pocketbook = {
      quota         = { requests_cpu = "4", requests_memory = "3Gi", limits_cpu = "12", limits_memory = "5Gi" }
      container_max = { cpu = "2", memory = "768Mi" }
    }
  }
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
  for_each = local.namespaces

  name          = each.key
  quota         = each.value.quota
  container_max = each.value.container_max
}
