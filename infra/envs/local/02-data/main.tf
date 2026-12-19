# Second layer of the full stand: the data the services keep, in the
# namespace data. So far Kafka and PostgreSQL.

locals {
  namespaces = data.terraform_remote_state.platform.outputs.namespaces
  node_ports = data.terraform_remote_state.platform.outputs.node_ports
}

module "kafka" {
  source = "../../../modules/kafka"

  name      = "kafka"
  namespace = local.namespaces.data

  # The version of the compose broker, apache/kafka:4.4.0.
  kafka_version = "4.4.0"
  storage_size  = "5Gi"

  broker_heap = "768m"
  broker_resources = {
    requests = { cpu = "500m", memory = "1Gi" }
    limits   = { cpu = "2", memory = "1536Mi" }
  }
  topic_operator_resources = {
    requests = { cpu = "50m", memory = "256Mi" }
    limits   = { cpu = "250m", memory = "384Mi" }
  }
  user_operator_resources = {
    requests = { cpu = "50m", memory = "256Mi" }
    limits   = { cpu = "250m", memory = "384Mi" }
  }
}

module "postgres" {
  source = "../../../modules/postgres"

  namespace = local.namespaces.data
  node_port = local.node_ports.postgres

  # PostgreSQL 19.0, the version of the compose stand, in the image the
  # operator's project builds for it; the date in the tag is the build.
  image    = "ghcr.io/cloudnative-pg/postgresql:19.0-202612140810-minimal-trixie@sha256:bd26815770c863bc4b93365fa90a978b7c82003e4795bd371250cecc5de6637b"
  database = var.postgres_database

  # The settings the compose stand runs PostgreSQL with
  # (deploy/compose/compose.yaml). fsync is off from the first start: under
  # the commits of a load run the disk of the Docker VM of a laptop stalls
  # for seconds on every flush. A commit is still answered after its WAL
  # record is written, so a killed process loses nothing it confirmed; only
  # a crash of the machine would, which the stand does not test.
  #
  # Of the 100 connections 3 are kept for the superuser, which the operator
  # connects as; the roles share the rest within their limits below.
  parameters = {
    fsync                          = "off"
    max_connections                = "100"
    superuser_reserved_connections = "3"
  }

  # The limits of postgres/init.sh of the compose stand: the server
  # connections PgBouncer may open for the role, and two for its migrations.
  service_roles = {
    wallet     = { connection_limit = 48, schemas = ["wallet", "bet"] }
    settlement = { connection_limit = 12, schemas = ["settlement"] }
    player     = { connection_limit = 7, schemas = ["player"] }
  }

  # Two connections: the check of the stand and the reads of a run.
  stand_account = {
    name             = var.stand_postgres_user
    connection_limit = 2
  }

  passwords = {
    (var.stand_postgres_user) = var.stand_postgres_password
    wallet                    = var.wallet_postgres_password
    settlement                = var.settlement_postgres_password
    player                    = var.player_postgres_password
  }

  storage_size = "5Gi"
  resources = {
    requests = { cpu = "500m", memory = "768Mi" }
    limits   = { cpu = "2", memory = "1Gi" }
  }
}
