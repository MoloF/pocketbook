# One Kafka broker run by Strimzi in KRaft mode: a single node is both its
# controller and its broker, as on the compose stand.

locals {
  # Strimzi names the pods of a node pool <cluster>-<pool>-<n>.
  node_pool = "dual-role"

  # The port of the listener of the clients.
  port = 9092
}

resource "kubernetes_manifest" "node_pool" {
  manifest = {
    apiVersion = "kafka.strimzi.io/v1"
    kind       = "KafkaNodePool"

    metadata = {
      name      = local.node_pool
      namespace = var.namespace
      labels = {
        "strimzi.io/cluster" = var.name
      }
    }

    spec = {
      replicas = 1
      roles    = ["controller", "broker"]

      # A volume and not the disk of the pod: the scenario that deletes the
      # broker pod expects every acknowledged record back. The claim goes
      # with the node pool.
      storage = {
        type = "jbod"
        volumes = [{
          id            = 0
          type          = "persistent-claim"
          size          = var.storage_size
          deleteClaim   = true
          kraftMetadata = "shared"
        }]
      }

      resources = var.broker_resources

      jvmOptions = {
        "-Xms" = var.broker_heap
        "-Xmx" = var.broker_heap
      }
    }
  }
}

resource "kubernetes_manifest" "kafka" {
  manifest = {
    apiVersion = "kafka.strimzi.io/v1"
    kind       = "Kafka"

    metadata = {
      name      = var.name
      namespace = var.namespace
    }

    spec = {
      kafka = {
        version = var.kafka_version

        # The one listener of the clients: SASL/SCRAM-SHA-512 over plain TCP
        # inside the cluster. A client without a user and its password is
        # turned away. Strimzi adds its own TLS listener for the replication
        # and for its operators.
        listeners = [{
          name = "scram"
          port = local.port
          type = "internal"
          tls  = false
          authentication = {
            type = "scram-sha-512"
          }
        }]

        # With the simple authorizer a user does only what the ACLs of its
        # KafkaUser allow.
        authorization = {
          type = "simple"
        }

        # The settings of the compose broker that the stand relies on.
        config = {
          # A topic exists because the stand declares it: a mistyped name in
          # a client is an error, not a new topic with the broker's defaults.
          "auto.create.topics.enable" = false

          # The defaults ask for three replicas, and there is one node.
          "offsets.topic.replication.factor"         = 1
          "transaction.state.log.replication.factor" = 1
          "transaction.state.log.min.isr"            = 1
          "default.replication.factor"               = 1
          "min.insync.replicas"                      = 1

          # A group on the stand starts with one consumer: the three seconds
          # the broker waits for more members would only delay it.
          "group.initial.rebalance.delay.ms" = 0

          # Six hours of records, and a segment that rolls every hour, as on
          # the compose stand: with the broker's week and its segments of
          # 1 GiB a topic of the feed alone would fill the volume.
          "log.retention.ms" = 21600000
          "log.roll.ms"      = 3600000
        }
      }

      # The topic and user operators read the KafkaTopic and KafkaUser
      # resources of the namespace of the broker. Strimzi turns watching
      # another namespace off by default.
      entityOperator = {
        topicOperator = {
          resources = var.topic_operator_resources
        }
        userOperator = {
          resources = var.user_operator_resources
        }
      }
    }
  }

  wait {
    condition {
      type   = "Ready"
      status = "True"
    }
  }

  timeouts {
    create = "10m"
    update = "10m"
  }

  depends_on = [kubernetes_manifest.node_pool]
}
