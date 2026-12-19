# Who may talk to whom on the stand. In the namespaces pocketbook and data
# nothing is allowed but what is written here:
#
#   - gRPC of wallet-service and player-service: from BFF only;
#   - HTTP of BFF: from web-proxy and the server of the site only;
#   - realtime-service and the site: from web-proxy only;
#   - web-proxy: from anywhere, the port of the host leads there;
#   - the ports of /healthz and /metrics: from Prometheus only;
#   - out of a process: DNS, the processes it calls, the data it uses at
#     their ports (PgBouncer, never PostgreSQL itself), and the Collector and
#     Pyroscope if it sends spans and profiles; k6 goes to web-proxy and
#     nowhere else;
#   - into the data: the same processes at the same ports; the pods of the
#     data among themselves, the operators and Prometheus; from the host,
#     through the ports kind publishes, PostgreSQL for the migrations and
#     Keycloak for the browser.
#
# The kubelet probes the pods from the node, which a NetworkPolicy never
# stops. The policies of the data live here, beside those of the processes
# they name.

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

  # What a process of the namespace uses in the namespace data, each pod by
  # its name and at its port of data_ports.
  uses = {
    wallet         = ["pgbouncer", "kafka"]
    settlement     = ["pgbouncer", "kafka"]
    player         = ["pgbouncer", "kafka"]
    line           = ["kafka", "redis"]
    feed-simulator = ["kafka"]
    realtime       = ["kafka"]
    bff            = ["redis", "keycloak"]
    site           = []
    web-proxy      = []
    k6             = []
  }

  # The processes each one calls, with the port, as callers allows them;
  # k6 loads the stand as a browser does, through web-proxy.
  calls = {
    for caller in keys(local.uses) : caller => concat(
      [for callee, rule in local.callers : { name = callee, port = local.processes[callee].ports[rule.port] } if contains(rule.from, caller)],
      caller == "k6" ? [{ name = "web-proxy", port = local.processes["web-proxy"].ports.http }] : [],
    )
  }

  name_label      = "app.kubernetes.io/name"
  namespace_label = "kubernetes.io/metadata.name"
  data_namespace  = local.platform.namespaces.data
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
          match_labels = { (local.namespace_label) = local.platform.namespaces.observability }
        }
        pod_selector {
          match_labels = { (local.name_label) = "prometheus" }
        }
      }
    }
  }
}

resource "kubernetes_network_policy_v1" "dns" {
  metadata {
    name      = "dns"
    namespace = local.namespace
  }

  spec {
    pod_selector {}
    policy_types = ["Egress"]

    egress {
      to {
        namespace_selector {
          match_labels = { (local.namespace_label) = "kube-system" }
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
  }
}

resource "kubernetes_network_policy_v1" "egress" {
  for_each = local.uses

  metadata {
    name      = "${each.key}-egress"
    namespace = local.namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = each.key }
    }
    policy_types = ["Egress"]

    dynamic "egress" {
      for_each = each.value

      content {
        to {
          namespace_selector {
            match_labels = { (local.namespace_label) = local.data_namespace }
          }
          pod_selector {
            match_labels = { (local.name_label) = egress.value }
          }
        }
        ports {
          port     = local.data_ports[egress.value]
          protocol = "TCP"
        }
      }
    }

    dynamic "egress" {
      for_each = local.calls[each.key]

      content {
        to {
          pod_selector {
            match_labels = { (local.name_label) = egress.value.name }
          }
        }
        ports {
          port     = egress.value.port
          protocol = "TCP"
        }
      }
    }

    # A Go service sends its spans to the Collector and its profiles to
    # Pyroscope.
    dynamic "egress" {
      for_each = {
        for name, telemetry in {
          otel-collector = { variable = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", port = local.collector_port }
          pyroscope      = { variable = "PYROSCOPE_SERVER_ADDRESS", port = local.pyroscope_port }
        } : name => telemetry.port if contains(keys(try(local.processes[each.key].env, {})), telemetry.variable)
      }

      content {
        to {
          namespace_selector {
            match_labels = { (local.namespace_label) = local.platform.namespaces.observability }
          }
          pod_selector {
            match_labels = { (local.name_label) = egress.key }
          }
        }
        ports {
          port     = egress.value
          protocol = "TCP"
        }
      }
    }
  }
}

# ------------------------------------------------------------------- data ---

resource "kubernetes_network_policy_v1" "data_default_deny" {
  metadata {
    name      = "default-deny"
    namespace = local.data_namespace
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress"]
  }
}

# PgBouncer reaches PostgreSQL and the operators of Kafka the broker; the
# operators of the namespace operators manage the pods; Prometheus scrapes
# them.
resource "kubernetes_network_policy_v1" "data_platform" {
  metadata {
    name      = "platform"
    namespace = local.data_namespace
  }

  spec {
    pod_selector {}
    policy_types = ["Ingress"]

    ingress {
      from {
        pod_selector {}
      }
      from {
        namespace_selector {
          match_labels = { (local.namespace_label) = local.platform.namespaces.operators }
        }
      }
      from {
        namespace_selector {
          match_labels = { (local.namespace_label) = local.platform.namespaces.observability }
        }
        pod_selector {
          match_labels = { (local.name_label) = "prometheus" }
        }
      }
    }
  }
}

resource "kubernetes_network_policy_v1" "data_processes" {
  for_each = local.data_ports

  metadata {
    name      = "${each.key}-processes"
    namespace = local.data_namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = each.key }
    }
    policy_types = ["Ingress"]

    ingress {
      ports {
        port     = each.value
        protocol = "TCP"
      }
      from {
        namespace_selector {
          match_labels = { (local.namespace_label) = local.namespace }
        }
        pod_selector {
          match_expressions {
            key      = local.name_label
            operator = "In"
            values   = [for name, uses in local.uses : name if contains(uses, each.key)]
          }
        }
      }
    }
  }
}

# The host reaches PostgreSQL and Keycloak through the ports kind publishes:
# such a connection comes from an address of the node, never from one of
# the pods.
resource "kubernetes_network_policy_v1" "data_host" {
  for_each = {
    postgresql = local.postgres_port
    keycloak   = local.data_ports.keycloak
  }

  metadata {
    name      = "${each.key}-host"
    namespace = local.data_namespace
  }

  spec {
    pod_selector {
      match_labels = { (local.name_label) = each.key }
    }
    policy_types = ["Ingress"]

    ingress {
      ports {
        port     = each.value
        protocol = "TCP"
      }
      from {
        ip_block {
          cidr   = "0.0.0.0/0"
          except = [local.pod_network]
        }
      }
    }
  }
}
