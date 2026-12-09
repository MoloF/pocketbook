# A local Kubernetes cluster in Docker. With no node list kind creates one
# node that is both control plane and worker.
resource "kind_cluster" "this" {
  name       = var.name
  node_image = "kindest/node:${var.node_image_tag}@${var.node_image_digest}"

  # Creation waits until the node reports Ready.
  wait_for_ready = true

  # With an explicit path kind writes the kubeconfig to this file only.
  # Without one it would add the cluster to the kubeconfig in the home
  # directory.
  kubeconfig_path = var.kubeconfig_path
}
