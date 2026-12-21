# A local Kubernetes cluster in Docker: one node that is both control plane
# and worker.
resource "kind_cluster" "this" {
  name       = var.name
  node_image = "kindest/node:${var.node_image_tag}@${var.node_image_digest}"

  # Creation waits until the node reports Ready.
  wait_for_ready = true

  # With an explicit path kind writes the kubeconfig to this file only.
  # Without one it would add the cluster to the kubeconfig in the home
  # directory.
  kubeconfig_path = var.kubeconfig_path

  kind_config {
    kind        = "Cluster"
    api_version = "kind.x-k8s.io/v1alpha4"

    node {
      role = "control-plane"

      # The kubelet rotates a container's log at containerLogMaxSize, 10 MiB
      # by default, and kubectl logs serves only the file it writes now. A
      # failure scenario judges the client by the whole log of its k6 Job, a
      # line for every bet, page and WebSocket event of 15 minutes, which may
      # come near that size: rotated, the log would judge a part of the run.
      # Like the ports below, it changes only through make infra-down and
      # make infra-up.
      kubeadm_config_patches = [
        <<-EOT
        kind: KubeletConfiguration
        containerLogMaxSize: 50Mi
        EOT
      ]

      # Docker publishes a port of the node container on the host, and a
      # NodePort Service of the same number takes it inside the cluster. A
      # node gets its ports only when it is created: a change here replaces
      # the cluster, and the new one would lack what the layers installed in
      # the old. Ports change through make infra-down and make infra-up.
      dynamic "extra_port_mappings" {
        for_each = var.port_mappings

        content {
          host_port      = extra_port_mappings.value.host_port
          container_port = extra_port_mappings.value.node_port
          listen_address = "127.0.0.1"
          protocol       = "TCP"
        }
      }
    }
  }
}
