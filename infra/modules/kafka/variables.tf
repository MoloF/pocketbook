variable "name" {
  description = "Name of the Kafka cluster: its Services and pods are named after it."
  type        = string
}

variable "namespace" {
  description = "Namespace of the broker, its node pool and its topics."
  type        = string
}

variable "kafka_version" {
  description = "Version of Kafka: one of those the Strimzi release runs."
  type        = string
}

variable "storage_size" {
  description = "Size of the volume of the broker, a Kubernetes quantity."
  type        = string
}

variable "broker_heap" {
  description = "Heap of the JVM of the broker, its least and its most, as -Xms and -Xmx take it."
  type        = string
}

variable "broker_resources" {
  description = "Requests and limits of the broker container."
  type = object({
    requests = object({ cpu = string, memory = string })
    limits   = object({ cpu = string, memory = string })
  })
}

variable "topic_operator_resources" {
  description = "Requests and limits of the topic operator container."
  type = object({
    requests = object({ cpu = string, memory = string })
    limits   = object({ cpu = string, memory = string })
  })
}

variable "user_operator_resources" {
  description = "Requests and limits of the user operator container."
  type = object({
    requests = object({ cpu = string, memory = string })
    limits   = object({ cpu = string, memory = string })
  })
}
