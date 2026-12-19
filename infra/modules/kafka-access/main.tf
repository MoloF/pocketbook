# The topics of the stand and a user per service, as infra/stand.yaml
# declares them. The broker creates no topic by itself, and the simple
# authorizer lets a user do only what the ACLs of its KafkaUser allow:
# another service's topic answers TOPIC_AUTHORIZATION_FAILED.

locals {
  # The operations a user needs on a topic it writes or reads, and on a
  # group it reads in. Describe lets the client learn the partitions.
  write_operations = ["Write", "Describe"]
  read_operations  = ["Read", "Describe"]

  acls = {
    for user, access in var.users : user => concat(
      [for topic in try(access.write, []) : { topic = topic, operations = local.write_operations }],
      [for topic in try(access.read, []) : { topic = topic, operations = local.read_operations }],
    )
  }
}

resource "kubernetes_manifest" "topic" {
  for_each = var.topics

  manifest = {
    apiVersion = "kafka.strimzi.io/v1"
    kind       = "KafkaTopic"

    metadata = {
      # A resource name has no dots; the topic keeps its own name.
      name      = replace(each.key, ".", "-")
      namespace = var.namespace
      labels    = { "strimzi.io/cluster" = var.cluster }
    }

    spec = {
      topicName  = each.key
      partitions = var.partitions
      replicas   = 1
      config     = each.value
    }
  }

  wait {
    condition {
      type   = "Ready"
      status = "True"
    }
  }
}

# The user operator takes the password from this Secret, and the service
# from its copy in its own namespace.
resource "random_password" "user" {
  for_each = var.users

  length  = 32
  special = false
}

resource "kubernetes_secret_v1" "user" {
  for_each = var.users

  metadata {
    name      = "kafka-user-${each.key}"
    namespace = var.namespace
  }

  data = {
    password = random_password.user[each.key].result
  }
}

resource "kubernetes_manifest" "user" {
  for_each = var.users

  manifest = {
    apiVersion = "kafka.strimzi.io/v1"
    kind       = "KafkaUser"

    metadata = {
      name      = each.key
      namespace = var.namespace
      labels    = { "strimzi.io/cluster" = var.cluster }
    }

    spec = {
      authentication = {
        type = "scram-sha-512"
        password = {
          valueFrom = {
            secretKeyRef = { name = kubernetes_secret_v1.user[each.key].metadata[0].name, key = "password" }
          }
        }
      }

      authorization = {
        type = "simple"
        acls = concat(
          try(each.value.read_all, false) ? [
            { resource = { type = "topic", name = "*", patternType = "literal" }, operations = local.read_operations },
          ] : [],
          [for acl in local.acls[each.key] : {
            resource   = { type = "topic", name = acl.topic, patternType = "literal" }
            operations = acl.operations
          }],
          [for group in try(each.value.groups, []) : {
            resource   = { type = "group", name = group, patternType = "literal" }
            operations = ["Read"]
          }],
          [for prefix in try(each.value.group_prefixes, []) : {
            resource   = { type = "group", name = prefix, patternType = "prefix" }
            operations = ["Read"]
          }],
        )
      }

      quotas = {
        producerByteRate  = var.quotas.producer_byte_rate
        consumerByteRate  = var.quotas.consumer_byte_rate
        requestPercentage = var.quotas.request_percentage
      }
    }
  }

  wait {
    condition {
      type   = "Ready"
      status = "True"
    }
  }

  depends_on = [kubernetes_manifest.topic]
}
