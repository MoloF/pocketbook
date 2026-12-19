# The observability of the stand: Prometheus with its operator,
# Alertmanager, kube-state-metrics and Grafana from kube-prometheus-stack;
# Loki, Tempo and the OpenTelemetry Collector as the compose stand runs
# them, with its files.

locals {
  compose = "${path.module}/../../../deploy/compose"

  # The OTLP/HTTP receiver of the Collector, where the services send their
  # spans.
  collector_port = 4318

  # The pods of the chart, by the labels the operator and the chart give
  # them: the Services below lead to them under the names the files of
  # compose use, and from the ports of the host.
  published = {
    prometheus   = { port = 9090, selector = { "app.kubernetes.io/name" = "prometheus" } }
    alertmanager = { port = 9093, selector = { "app.kubernetes.io/name" = "alertmanager" } }
    grafana      = { port = 3000, selector = { "app.kubernetes.io/name" = "grafana" } }
  }
}

resource "helm_release" "kube_prometheus_stack" {
  name       = "monitoring"
  namespace  = var.namespace
  repository = "https://prometheus-community.github.io/helm-charts"
  chart      = "kube-prometheus-stack"
  version    = var.chart_version
  timeout    = 600

  values = [yamlencode({
    fullnameOverride = "monitoring"

    # The rules of the stand are its own; those of the chart watch a cluster
    # of many nodes.
    defaultRules = { create = false }

    # One node in Docker: its metrics are the host's, which the stand does
    # not judge. etcd, the scheduler, the controller manager and kube-proxy
    # of kind listen on 127.0.0.1 inside the node and cannot be scraped. The
    # API server and CoreDNS could be, but no rule or dashboard of the stand
    # reads them, and the API server alone brings tens of thousands of
    # series into a Prometheus held to its limit. The kubelet, with the
    # containers' cAdvisor, is scraped.
    nodeExporter          = { enabled = false }
    kubeEtcd              = { enabled = false }
    kubeControllerManager = { enabled = false }
    kubeScheduler         = { enabled = false }
    kubeProxy             = { enabled = false }
    kubeApiServer         = { enabled = false }
    coreDns               = { enabled = false }

    # Without webhooks the operator needs no certificate made by a job. It
    # puts a reloader of the configuration beside Prometheus and beside
    # Alertmanager, a row of the table of its own.
    prometheusOperator = {
      admissionWebhooks        = { enabled = false }
      tls                      = { enabled = false }
      resources                = var.resources["prometheus-operator"]
      prometheusConfigReloader = { resources = var.resources["config-reloader"] }
    }

    prometheus = {
      prometheusSpec = {
        retention          = var.retention
        scrapeInterval     = var.scrape_interval
        evaluationInterval = var.scrape_interval
        resources          = var.resources.prometheus

        # Every ServiceMonitor, PodMonitor and rule of the cluster, not
        # only those labelled for this release.
        serviceMonitorSelectorNilUsesHelmValues = false
        podMonitorSelectorNilUsesHelmValues     = false
        ruleSelectorNilUsesHelmValues           = false
        probeSelectorNilUsesHelmValues          = false
        scrapeConfigSelectorNilUsesHelmValues   = false
      }
    }

    alertmanager = {
      alertmanagerSpec = {
        resources = var.resources.alertmanager
      }
    }

    kube-state-metrics = {
      resources = var.resources["kube-state-metrics"]
    }

    grafana = {
      resources     = var.resources.grafana
      testFramework = { enabled = false }

      admin = {
        existingSecret = kubernetes_secret_v1.grafana_admin.metadata[0].name
        userKey        = "admin-user"
        passwordKey    = "admin-password"
      }

      # The data sources of the compose stand, from its file: Prometheus,
      # Tempo and Loki at the names the Services here give them.
      sidecar = {
        resources = var.resources["grafana-sidecar"]
        datasources = {
          defaultDatasourceEnabled = false
          alertmanager             = { enabled = false }
        }
      }
      datasources = {
        "datasources.yaml" = yamldecode(file("${local.compose}/grafana/datasources.yaml"))
      }

      # No usage statistics and no update checks are sent to the vendor.
      "grafana.ini" = {
        analytics = {
          reporting_enabled        = false
          check_for_updates        = false
          check_for_plugin_updates = false
        }
      }
    }
  })]
}

resource "kubernetes_secret_v1" "grafana_admin" {
  metadata {
    name      = "grafana-admin"
    namespace = var.namespace
  }

  data = {
    admin-user     = var.grafana_admin.user
    admin-password = var.grafana_admin.password
  }
}

resource "kubernetes_service_v1" "published" {
  for_each = local.published

  metadata {
    name      = each.key
    namespace = var.namespace
  }

  spec {
    type     = "NodePort"
    selector = each.value.selector

    port {
      name        = "http"
      port        = each.value.port
      target_port = each.value.port
      node_port   = var.node_ports[each.key]
    }
  }

  depends_on = [helm_release.kube_prometheus_stack]
}

module "loki" {
  source = "../compose-service"

  name      = "loki"
  namespace = var.namespace
  image     = var.images.loki
  args      = ["-config.file=/etc/loki/local-config.yaml"]
  files = {
    "/etc/loki/local-config.yaml" = file("${local.compose}/loki.yaml")
  }
  ports         = { http = 3100 }
  probe         = { port = 3100, http_path = "/ready", startup_seconds = 120 }
  resources     = var.resources.loki
  run_as_user   = 10001
  writable_dirs = ["/loki"]
}

module "tempo" {
  source = "../compose-service"

  name      = "tempo"
  namespace = var.namespace
  image     = var.images.tempo
  args      = ["-target=all", "-config.file=/etc/tempo/tempo.yaml"]
  files = {
    "/etc/tempo/tempo.yaml" = file("${local.compose}/tempo.yaml")
  }
  ports         = { http = 3200, otlp-grpc = 4317 }
  probe         = { port = 3200, http_path = "/ready", startup_seconds = 120 }
  resources     = var.resources.tempo
  run_as_user   = 10001
  writable_dirs = ["/var/tempo"]
}

# The services send every span here. Tail sampling keeps the errors, the
# slow traces and a share of the rest for Tempo; the pipeline of the canary
# writes every span to /spans. A limiter of memory, laid over the file of
# the compose stand, keeps the process under its limit.
module "otel_collector" {
  source = "../compose-service"

  name      = "otel-collector"
  namespace = var.namespace
  image     = var.images.otel_collector
  files = {
    "/etc/otelcol-contrib/config.yaml"         = file("${local.compose}/otel-collector.yaml")
    "/etc/otelcol-contrib/memory-limiter.yaml" = file("${path.module}/../../../deploy/kind/otel-collector/memory-limiter.yaml")
  }
  args = ["--config=/etc/otelcol-contrib/config.yaml", "--config=/etc/otelcol-contrib/memory-limiter.yaml"]
  env = {
    TRACE_SAMPLING_DECISION_WAIT     = var.trace_sampling.decision_wait
    TRACE_SAMPLING_SLOW_THRESHOLD_MS = var.trace_sampling.slow_threshold_ms
    TRACE_SAMPLING_REST_PERCENT      = var.trace_sampling.rest_percent
  }
  ports         = { otlp-http = local.collector_port, health = 13133 }
  probe         = { port = 13133, http_path = "/" }
  resources     = var.resources["otel-collector"]
  run_as_user   = 10001
  writable_dirs = ["/spans"]

  depends_on = [module.tempo]
}
