variable "namespace" {
  description = "Namespace of the instance, its Service and the secrets of its roles."
  type        = string
}

variable "image" {
  description = "Image of PostgreSQL built for CloudNativePG, with its digest. The operator reads the major version from the tag."
  type        = string
}

variable "database" {
  description = "Name of the database of the stand, the one the services connect to."
  type        = string
}

variable "parameters" {
  description = "Settings of the server the stand changes, as postgresql.conf names them. The values are strings."
  type        = map(string)
}

variable "service_roles" {
  description = "Role of each service, by its name: its connection limit and the schemas it owns. The search path of the role is the schema of its own name."
  type = map(object({
    connection_limit = number
    schemas          = list(string)
  }))
}

variable "stand_account" {
  description = "Account the stand checks and reads the database with: it reads every table and writes none."
  type = object({
    name             = string
    connection_limit = number
  })
}

variable "passwords" {
  description = "Password of every role above, the account of the stand included, by the name of the role."
  type        = map(string)
  sensitive   = true
}

variable "storage_size" {
  description = "Size of the volume of the instance, a Kubernetes quantity."
  type        = string
}

variable "resources" {
  description = "Requests and limits of the PostgreSQL container."
  type = object({
    requests = object({ cpu = string, memory = string })
    limits   = object({ cpu = string, memory = string })
  })
}

variable "node_port" {
  description = "Node port of the Service postgres, which a port of the host leads to."
  type        = number
}
