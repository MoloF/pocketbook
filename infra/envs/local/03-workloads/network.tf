# Who may talk to whom in the namespace pocketbook. Nothing is allowed but
# what is written here:
#
#   - gRPC of wallet-service and player-service: from BFF only;
#   - HTTP of BFF: from web-proxy and the server of the site only;
#   - realtime-service and the site: from web-proxy only;
#   - web-proxy: from anywhere, the port of the host leads there;
#   - the ports of /healthz and /metrics: from Prometheus only;
#   - out of the namespace: to DNS, to the data and to the Collector; k6
#     goes to web-proxy and nowhere else.
#
# The kubelet probes the pods from the node, which a NetworkPolicy never
# stops.

locals {
  # Who reaches a port of a release besides Prometheus, by the release and
  # the name of its port.
  callers = {
    wallet   = { port = "grpc", from = ["bff"] }
    player   = { port = "grpc", from = ["bff"] }
    bff      = { port = "http", from = ["web-proxy", "site"] }
    realtime = { port = "http", from = ["web-proxy"] }
    site     = { port = "http", from = ["web-proxy"] }
  }

  name_label = "app.kubernetes.io/name"
}

resource "kubernetes_network_policy_v1" "default_deny" {
  metadata {
    name      = "default-deny"
    namespace = local.namespace
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress", "Egress"]
  }
}

resource "kubernetes_network_policy_v1" "callers" {
  for_each = local.callers

  metadata {
    name      = "${each.key}-callers"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = each.key }
    }
    policy_types = ["Ingress"]

    ingress {
      ports {
        port     = local.processes[each.key].ports[each.value.port]
        protocol = "TCP"
      }

      dynamic "from" {
        for_each = each.value.from

        content {
          pod_selector {
            match_labels = { (local.name_label) = from.value }
          }
        }
      }
    }
  }
}

resource "kubernetes_network_policy_v1" "web_proxy" {
  metadata {
    name      = "web-proxy-anyone"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = "web-proxy" }
    }
    policy_types = ["Ingress"]

    ingress {
      ports {
        port     = local.processes["web-proxy"].ports.http
        protocol = "TCP"
      }
    }
  }
}

resource "kubernetes_network_policy_v1" "prometheus" {
  for_each = { for name, release in local.processes : name => release if name != "web-proxy" }

  metadata {
    name      = "${each.key}-prometheus"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = each.key }
    }
    policy_types = ["Ingress"]

    ingress {
      ports {
        port     = each.value.ports[each.value.admin]
        protocol = "TCP"
      }

      from {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = local.platform.namespaces.observability }
        }
        pod_selector {
          match_labels = { (local.name_label) = "prometheus" }
        }
      }
    }
  }
}

# Every process but k6 reaches DNS, the data, the Collector and the other
# processes of the namespace, whose own policies decide whether they answer.
resource "kubernetes_network_policy_v1" "egress" {
  metadata {
    name      = "egress"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_expressions {
        key      = local.name_label
        operator = "NotIn"
        values   = ["k6"]
      }
    }
    policy_types = ["Egress"]

    egress {
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = "kube-system" }
        }
      }
      ports {
        port     = 53
        protocol = "UDP"
      }
      ports {
        port     = 53
        protocol = "TCP"
      }
    }

    egress {
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = local.platform.namespaces.data }
        }
      }
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = local.platform.namespaces.observability }
        }
        pod_selector {
          match_labels = { (local.name_label) = "otel-collector" }
        }
      }
      to {
        pod_selector {}
      }
    }
  }
}

# The job of k6 loads the stand as a browser does: through web-proxy.
resource "kubernetes_network_policy_v1" "k6" {
  metadata {
    name      = "k6-to-web-proxy"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = "k6" }
    }
    policy_types = ["Egress"]

    egress {
      to {
        namespace_selector {
          match_labels = { "kubernetes.io/metadata.name" = "kube-system" }
        }
      }
      ports {
        port     = 53
        protocol = "UDP"
      }
      ports {
        port     = 53
        protocol = "TCP"
      }
    }

    egress {
      to {
        pod_selector {
          match_labels = { (local.name_label) = "web-proxy" }
        }
      }
      ports {
        port     = local.processes["web-proxy"].ports.http
        protocol = "TCP"
      }
    }
  }
}
