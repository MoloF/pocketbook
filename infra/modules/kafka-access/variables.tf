variable "namespace" {
  description = "Namespace of the broker, where its operators read the topics and the users."
  type        = string
}

variable "cluster" {
  description = "Name of the Kafka cluster the topics and the users belong to."
  type        = string
}

variable "partitions" {
  description = "Partitions of every topic."
  type        = number
}

# Not a map of strings: the settings of a topic are a free-form field of the
# KafkaTopic, and the provider wants back the object it was given.
variable "topics" {
  description = "Settings of every topic by its name, the table kafka.topics of infra/stand.yaml."
  type        = any
}

variable "users" {
  description = "Access of every user by its name, the table kafka.users of infra/stand.yaml: the topics it writes and reads, its groups and the prefixes of its groups, or read_all."
  type        = any
}

variable "quotas" {
  description = "Quota of every user, the table kafka.quotas of infra/stand.yaml."
  type = object({
    producer_byte_rate = number
    consumer_byte_rate = number
    request_percentage = number
  })
}
