# A container of the compose stand run in the cluster: the same image, the
# same files of deploy/compose mounted where compose mounts them, and the
# passwords of .env in a Secret. One replica, behind a Service of its name.

locals {
  labels = {
    "app.kubernetes.io/name" = var.name
  }

  # A ConfigMap key is a file name, not a path: each file is mounted on its
  # own at the path compose mounts it at.
  files = { for path, content in var.files : basename(path) => { path = path, content = content } }
}

resource "kubernetes_config_map_v1" "files" {
  metadata {
    name      = "${var.name}-files"
    namespace = var.namespace
  }

  data = { for key, file in local.files : key => file.content }
}

resource "kubernetes_secret_v1" "env" {
  metadata {
    name      = "${var.name}-env"
    namespace = var.namespace
  }

  data = var.secret_env
}

# Of its own, without a token: the process never calls the API of the
# cluster.
resource "kubernetes_service_account_v1" "this" {
  metadata {
    name      = var.name
    namespace = var.namespace
  }

  automount_service_account_token = false
}

resource "kubernetes_deployment_v1" "this" {
  metadata {
    name      = var.name
    namespace = var.namespace
    labels    = local.labels
  }

  spec {
    replicas = 1

    # The old pod goes before the new one starts: its port, its pool and its
    # memory are counted once.
    strategy {
      type = "Recreate"
    }

    selector {
      match_labels = local.labels
    }

    template {
      metadata {
        labels = local.labels

        # A changed file or password rolls the pod, which reads them only
        # when it starts.
        annotations = {
          "checksum/files"   = sha256(jsonencode(var.files))
          "checksum/secrets" = nonsensitive(sha256(jsonencode(var.secret_env)))
        }
      }

      spec {
        service_account_name             = kubernetes_service_account_v1.this.metadata[0].name
        automount_service_account_token  = false
        termination_grace_period_seconds = var.termination_grace_seconds

        security_context {
          run_as_non_root = true
          run_as_user     = var.run_as_user
          run_as_group    = var.run_as_user

          seccomp_profile {
            type = "RuntimeDefault"
          }
        }

        container {
          name    = var.name
          image   = var.image
          command = var.command
          args    = var.args

          dynamic "port" {
            for_each = var.ports

            content {
              name           = port.key
              container_port = port.value
            }
          }

          dynamic "env" {
            for_each = var.env

            content {
              name  = env.key
              value = env.value
            }
          }

          dynamic "env" {
            for_each = nonsensitive(toset(keys(var.secret_env)))

            content {
              name = env.value

              value_from {
                secret_key_ref {
                  name = kubernetes_secret_v1.env.metadata[0].name
                  key  = env.value
                }
              }
            }
          }

          resources {
            requests = var.resources.requests
            limits   = var.resources.limits
          }

          security_context {
            allow_privilege_escalation = false
            read_only_root_filesystem  = var.read_only_root

            capabilities {
              drop = ["ALL"]
            }
          }

          dynamic "volume_mount" {
            for_each = local.files

            content {
              name       = "files"
              mount_path = volume_mount.value.path
              sub_path   = volume_mount.key
              read_only  = true
            }
          }

          dynamic "volume_mount" {
            for_each = var.writable_dirs

            content {
              name       = "writable-${volume_mount.key}"
              mount_path = volume_mount.value
            }
          }

          readiness_probe {
            period_seconds    = 5
            failure_threshold = 3

            dynamic "http_get" {
              for_each = var.probe.http_path == null ? [] : [var.probe]

              content {
                path = http_get.value.http_path
                port = http_get.value.port
              }
            }

            dynamic "tcp_socket" {
              for_each = var.probe.http_path == null ? [var.probe] : []

              content {
                port = tcp_socket.value.port
              }
            }
          }

          # A slow start, Keycloak's, is waited for here and not counted
          # against the readiness above.
          startup_probe {
            period_seconds    = 5
            failure_threshold = ceil(var.probe.startup_seconds / 5)

            dynamic "http_get" {
              for_each = var.probe.http_path == null ? [] : [var.probe]

              content {
                path = http_get.value.http_path
                port = http_get.value.port
              }
            }

            dynamic "tcp_socket" {
              for_each = var.probe.http_path == null ? [var.probe] : []

              content {
                port = tcp_socket.value.port
              }
            }
          }

          dynamic "lifecycle" {
            for_each = var.pre_stop_command == null ? [] : [var.pre_stop_command]

            content {
              pre_stop {
                exec {
                  command = lifecycle.value
                }
              }
            }
          }
        }

        volume {
          name = "files"

          config_map {
            name = kubernetes_config_map_v1.files.metadata[0].name
          }
        }

        dynamic "volume" {
          for_each = var.writable_dirs

          content {
            name = "writable-${volume.key}"

            empty_dir {}
          }
        }
      }
    }
  }

  # Ready before the next resources: a service the layer after this one
  # starts finds it answering.
  wait_for_rollout = true

  timeouts {
    create = "10m"
    update = "10m"
  }
}

resource "kubernetes_service_v1" "this" {
  metadata {
    name      = var.name
    namespace = var.namespace
  }

  spec {
    type     = length(var.node_ports) > 0 ? "NodePort" : "ClusterIP"
    selector = local.labels

    dynamic "port" {
      for_each = var.ports

      content {
        name        = port.key
        port        = port.value
        target_port = port.value
        node_port   = lookup(var.node_ports, port.key, null)
      }
    }
  }
}
