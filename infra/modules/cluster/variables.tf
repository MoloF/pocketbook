variable "name" {
  description = "Name of the kind cluster."
  type        = string
}

variable "node_image_tag" {
  description = "Tag of the kindest/node image: the Kubernetes version of the cluster."
  type        = string
}

variable "node_image_digest" {
  description = "Digest of the kindest/node image, with the sha256: prefix. A tag can be moved to another image, a digest cannot."
  type        = string
}

variable "kubeconfig_path" {
  description = "File the kubeconfig of the cluster is written to."
  type        = string
}
