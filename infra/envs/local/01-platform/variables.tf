variable "cluster_name" {
  description = "Name of the kind cluster. The Makefile looks for the cluster by the same name (KIND_CLUSTER)."
  type        = string
  default     = "pocketbook"
}

# kind supports only the node images listed in the notes of its own release,
# and the provider has kind built in: provider 0.13.0 carries kind v0.33.0.
# The tag and the digest below are a pair from those notes and change together
# with the provider version.
variable "node_image_tag" {
  description = "Tag of the kindest/node image: the Kubernetes version of the cluster."
  type        = string
  default     = "v1.37.0"
}

variable "node_image_digest" {
  description = "Digest of the kindest/node image with the tag above, with the sha256: prefix."
  type        = string
  default     = "sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5"
}

# The two stands never run together and publish the same ports, so the
# clients of the host reach either one at the same addresses. make passes the
# values of .env; the defaults are those of .env.example.
variable "host_ports" {
  description = "Ports of 127.0.0.1 on the host the stand publishes, by what answers there."
  type = object({
    web_proxy    = number
    keycloak     = number
    grafana      = number
    prometheus   = number
    alertmanager = number
    postgres     = number
  })
  default = {
    web_proxy    = 8000
    keycloak     = 8080
    grafana      = 3000
    prometheus   = 9090
    alertmanager = 9093
    postgres     = 5432
  }
}
