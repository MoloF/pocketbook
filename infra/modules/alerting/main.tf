# The alerts and the dashboards of the stand, from the files of the
# repository: the rules of infra/alerts/rules.yaml as a PrometheusRule, which
# the operator of Prometheus loads, and the dashboards of infra/dashboards
# as ConfigMaps, which the sidecar of Grafana loads into its folder.

resource "kubernetes_manifest" "rules" {
  manifest = {
    apiVersion = "monitoring.coreos.com/v1"
    kind       = "PrometheusRule"

    metadata = {
      name      = "pocketbook"
      namespace = var.namespace
    }

    spec = yamldecode(file(var.rules_file))
  }
}

resource "kubernetes_config_map_v1" "dashboard" {
  for_each = fileset(var.dashboards_dir, "*.json")

  metadata {
    name      = "dashboard-${trimsuffix(each.value, ".json")}"
    namespace = var.namespace
    # The label the sidecar of Grafana looks for.
    labels = { grafana_dashboard = "1" }
  }

  data = {
    (each.value) = file("${var.dashboards_dir}/${each.value}")
  }
}
