variable "name" {
  description = "Name of the namespace."
  type        = string
}

variable "quota" {
  description = "Requests and limits of CPU and memory all the pods of the namespace may hold together, in Kubernetes quantities."
  type = object({
    requests_cpu    = string
    requests_memory = string
    limits_cpu      = string
    limits_memory   = string
  })
}

variable "container_max" {
  description = "The highest limits of CPU and memory one container may state."
  type = object({
    cpu    = string
    memory = string
  })
}

# Small on purpose: the charts and operators of the stand state the
# resources of their main containers, so the defaults reach only the helpers
# around them.
variable "container_default" {
  description = "Requests and limits a container gets when it states none."
  type = object({
    requests_cpu    = string
    requests_memory = string
    limits_cpu      = string
    limits_memory   = string
  })
  default = {
    requests_cpu    = "50m"
    requests_memory = "64Mi"
    limits_cpu      = "250m"
    limits_memory   = "128Mi"
  }
}
