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

variable "port_mappings" {
  description = "Ports of the host published on 127.0.0.1, by name: each one leads to the node port of the same entry."
  type = map(object({
    host_port = number
    node_port = number
  }))
  default = {}

  validation {
    condition     = alltrue([for mapping in values(var.port_mappings) : mapping.node_port >= 30000 && mapping.node_port <= 32767])
    error_message = "A node port must lie in the NodePort range of Kubernetes, 30000-32767."
  }
}
