# The operators of Kafka and PostgreSQL, from the charts of their projects.
# The API of an operator changes from release to release, and a chart
# version pins the operator, its images and its CRDs together. Helm installs
# the CRDs of a chart's crds/ directory and never upgrades them: a chart
# version changes through make infra-down and make infra-up.
#
# Both releases wait until their operator is ready: the webhooks of
# CloudNativePG refuse every Cluster while the operator is down, and the next
# layer creates one right away. Both come after the budgets of their
# namespaces: a pod created before the limit range would get no defaults.

locals {
  # Strimzi 1.4.0 runs Kafka 4.3.x and 4.4.0, the version of the compose
  # stand, on the API kafka.strimzi.io/v1.
  strimzi_chart_version = "1.4.0"

  # The chart 0.30.0 carries CloudNativePG 1.31.0.
  cloudnative_pg_chart_version = "0.30.0"

  # Image pulls on a cold machine take minutes.
  operator_install_timeout = 600
}

resource "helm_release" "strimzi" {
  name       = "strimzi"
  namespace  = module.namespace["operators"].name
  repository = "https://strimzi.io/charts/"
  chart      = "strimzi-kafka-operator"
  version    = local.strimzi_chart_version
  timeout    = local.operator_install_timeout

  values = [yamlencode({
    # The operator watches its own namespace and the one of the broker.
    watchNamespaces = [module.namespace["data"].name]

    resources = {
      requests = { cpu = "100m", memory = "384Mi" }
      limits   = { cpu = "500m", memory = "384Mi" }
    }
  })]

  depends_on = [module.namespace]
}

resource "helm_release" "cloudnative_pg" {
  name       = "cloudnative-pg"
  namespace  = module.namespace["operators"].name
  repository = "https://cloudnative-pg.github.io/charts"
  chart      = "cloudnative-pg"
  version    = local.cloudnative_pg_chart_version
  timeout    = local.operator_install_timeout

  values = [yamlencode({
    resources = {
      requests = { cpu = "50m", memory = "128Mi" }
      limits   = { cpu = "250m", memory = "256Mi" }
    }
  })]

  depends_on = [module.namespace]
}
