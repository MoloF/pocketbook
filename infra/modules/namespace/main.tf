# A namespace with a budget: what its pods may ask for and hold together,
# and what a single container may.
resource "kubernetes_namespace_v1" "this" {
  metadata {
    name = var.name
  }
}

# Under a quota on CPU and memory the API server admits a pod only when every
# container of it states its requests and limits; the limit range below
# fills them in for a container that states none.
resource "kubernetes_resource_quota_v1" "this" {
  metadata {
    name      = "budget"
    namespace = kubernetes_namespace_v1.this.metadata[0].name
  }

  spec {
    hard = {
      "requests.cpu"    = var.quota.requests_cpu
      "requests.memory" = var.quota.requests_memory
      "limits.cpu"      = var.quota.limits_cpu
      "limits.memory"   = var.quota.limits_memory
    }
  }
}

resource "kubernetes_limit_range_v1" "this" {
  metadata {
    name      = "containers"
    namespace = kubernetes_namespace_v1.this.metadata[0].name
  }

  spec {
    limit {
      type = "Container"

      default_request = {
        cpu    = var.container_default.requests_cpu
        memory = var.container_default.requests_memory
      }

      default = {
        cpu    = var.container_default.limits_cpu
        memory = var.container_default.limits_memory
      }

      max = {
        cpu    = var.container_max.cpu
        memory = var.container_max.memory
      }
    }
  }
}
