variable "name" {
  description = "Name of the service of compose: of the Deployment, the Service and the pod's label."
  type        = string
}

variable "namespace" {
  description = "Namespace the service runs in."
  type        = string
}

variable "image" {
  description = "Image, the one compose.yaml names."
  type        = string
}

variable "command" {
  description = "Entrypoint of the container, as compose's entrypoint; null keeps the image's."
  type        = list(string)
  default     = null
}

variable "args" {
  description = "Arguments of the container, as compose's command; null keeps the image's."
  type        = list(string)
  default     = null
}

variable "files" {
  description = "Files of deploy/compose by the path compose mounts each at, with their content."
  type        = map(string)
  default     = {}
}

variable "env" {
  description = "Variables of the container that hold no secret."
  type        = map(string)
  default     = {}
}

variable "secret_env" {
  description = "Variables of the container that hold a password or a secret: they reach the pod from a Secret."
  type        = map(string)
  default     = {}
  sensitive   = true
}

variable "ports" {
  description = "Ports the container listens on, by name; the Service publishes each at the same number."
  type        = map(number)
}

variable "node_ports" {
  description = "Node port of a port above, by its name: the Service becomes a NodePort one, which a port of the host leads to."
  type        = map(number)
  default     = {}
}

variable "probe" {
  description = "How the pod shows it is ready: an HTTP path on a port, or with no path the port open; startup_seconds is the longest its start may take."
  type = object({
    port            = number
    http_path       = optional(string)
    startup_seconds = optional(number, 60)
  })
}

variable "resources" {
  description = "Requests and limits of the container, a row of infra/stand.yaml."
  type = object({
    requests = object({ cpu = string, memory = string })
    limits   = object({ cpu = string, memory = string })
  })
}

variable "run_as_user" {
  description = "User and group the container runs as; null keeps the image's, which then must be numeric."
  type        = number
  default     = null
}

variable "read_only_root" {
  description = "Whether the root of the container is read-only; it writes then only to writable_dirs."
  type        = bool
  default     = true
}

variable "writable_dirs" {
  description = "Directories the container writes to, each an empty directory of the pod."
  type        = list(string)
  default     = []
}

variable "pre_stop_command" {
  description = "Command run in the container before Kubernetes stops it, as compose's stop_signal; null runs none."
  type        = list(string)
  default     = null
}

variable "termination_grace_seconds" {
  description = "Time the container has to stop."
  type        = number
  default     = 30
}
