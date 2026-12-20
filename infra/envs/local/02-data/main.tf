# Second layer of the full stand: what the services keep and what watches
# them. Kafka, PostgreSQL behind PgBouncer, Redis and Keycloak in the
# namespace data; Prometheus, Alertmanager, Grafana, Loki, Tempo, the
# Collector and Pyroscope in the namespace observability.

locals {
  namespaces = data.terraform_remote_state.platform.outputs.namespaces
  node_ports = data.terraform_remote_state.platform.outputs.node_ports
  host_ports = data.terraform_remote_state.platform.outputs.host_ports

  stand     = yamldecode(file("${path.module}/../../../stand.yaml"))
  resources = local.stand.workloads
  compose   = "${path.module}/../../../../deploy/compose"

  # The ports of PgBouncer, Redis and Keycloak, those of the compose stand;
  # the third layer opens them, with those of Kafka, PostgreSQL and the
  # Collector, in its NetworkPolicies.
  ports = { pgbouncer = 6432, redis = 6379, keycloak = 8080 }

  # The images of deploy/compose/compose.yaml: kind runs what compose runs.
  images = {
    pgbouncer      = "ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie"
    redis          = "redis:8.12.2"
    keycloak       = "quay.io/keycloak/keycloak:26.8.2"
    loki           = "grafana/loki:3.7.11"
    tempo          = "grafana/tempo:3.1.1"
    otel_collector = "otel/opentelemetry-collector-contrib:0.166.0"
    pyroscope      = "grafana/pyroscope:2.5.1"
  }
}

module "kafka" {
  source = "../../../modules/kafka"

  name      = "kafka"
  namespace = local.namespaces.data

  # The version of the compose broker, apache/kafka:4.4.0.
  kafka_version = "4.4.0"
  storage_size  = "5Gi"

  broker_heap              = "768m"
  broker_resources         = local.resources.data.kafka
  topic_operator_resources = local.resources.data["topic-operator"]
  user_operator_resources  = local.resources.data["user-operator"]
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
  # Of the connections some are kept for the superuser, which the operator
  # connects as; the roles share the rest within their limits.
  parameters = {
    fsync                          = "off"
    max_connections                = tostring(local.stand.postgres.max_connections)
    superuser_reserved_connections = tostring(local.stand.postgres.superuser_reserved_connections)
  }

  service_roles = local.stand.postgres.roles

  stand_account = {
    name             = var.stand_postgres_user
    connection_limit = local.stand.postgres.stand_connection_limit
  }

  passwords = {
    (var.stand_postgres_user) = var.stand_postgres_password
    wallet                    = var.wallet_postgres_password
    settlement                = var.settlement_postgres_password
    player                    = var.player_postgres_password
  }

  storage_size = "5Gi"
  resources    = local.resources.data.postgres
}

# Its aliases, users and limits are those of the compose stand
# (pgbouncer/pgbouncer.ini); the host postgres in it is the Service of that
# name in front of the instance.
module "pgbouncer" {
  source = "../../../modules/compose-service"

  name      = "pgbouncer"
  namespace = local.namespaces.data
  image     = local.images.pgbouncer
  command   = ["sh", "/etc/pgbouncer/start.sh"]
  files = {
    "/etc/pgbouncer/pgbouncer.ini" = file("${local.compose}/pgbouncer/pgbouncer.ini")
    "/etc/pgbouncer/pg_hba.conf"   = file("${local.compose}/pgbouncer/pg_hba.conf")
    "/etc/pgbouncer/start.sh"      = file("${local.compose}/pgbouncer/start.sh")
  }
  secret_env = {
    WALLET_POSTGRES_PASSWORD     = var.wallet_postgres_password
    SETTLEMENT_POSTGRES_PASSWORD = var.settlement_postgres_password
    PLAYER_POSTGRES_PASSWORD     = var.player_postgres_password
    PGBOUNCER_STATS_PASSWORD     = var.pgbouncer_stats_password
  }
  ports         = { pgbouncer = local.ports.pgbouncer }
  probe         = { port = local.ports.pgbouncer }
  resources     = local.resources.data.pgbouncer
  run_as_user   = 998
  writable_dirs = ["/var/run/pgbouncer"]

  # PgBouncer 1.26 waits for every client to leave on SIGTERM, and a
  # connected service would hold its stop to the end of the grace period:
  # SIGINT, compose's stop_signal, waits only for the transactions in flight.
  pre_stop_command = ["sh", "-c", "kill -INT 1"]

  depends_on = [module.postgres]
}

# One Redis for the whole stand, with the limits and users of the compose
# stand (redis/redis.conf, redis/users.acl). The script renders the users
# with the passwords, then starts the server as the user redis of the image.
module "redis" {
  source = "../../../modules/compose-service"

  name      = "redis"
  namespace = local.namespaces.data
  image     = local.images.redis
  command   = ["sh", "/opt/pocketbook/start.sh"]
  files = {
    "/etc/redis/redis.conf"     = file("${local.compose}/redis/redis.conf")
    "/opt/pocketbook/users.acl" = file("${local.compose}/redis/users.acl")
    "/opt/pocketbook/start.sh"  = file("${local.compose}/redis/start.sh")
  }
  secret_env = {
    LINE_REDIS_PASSWORD      = var.line_redis_password
    LINE_LOAD_REDIS_PASSWORD = var.line_load_redis_password
    BFF_REDIS_PASSWORD       = var.bff_redis_password
    ADMIN_REDIS_PASSWORD     = var.admin_redis_password
  }
  ports         = { redis = local.ports.redis }
  probe         = { port = local.ports.redis }
  resources     = local.resources.data.redis
  run_as_user   = 999
  writable_dirs = ["/run/redis"]
}

# Development mode with the realm of the project, imported at the start from
# the file of the compose stand, which holds placeholders and no secret.
#
# The browser reaches Keycloak at the port of the host, and the tokens name
# that address as their issuer; the services reach it at its Service, the
# back channel, which Keycloak answers under its own name.
module "keycloak" {
  source = "../../../modules/compose-service"

  name      = "keycloak"
  namespace = local.namespaces.data
  image     = local.images.keycloak
  args      = ["start-dev", "--import-realm"]
  files = {
    "/opt/keycloak/data/import/pocketbook-realm.json" = file("${local.compose}/keycloak/pocketbook-realm.json")
  }
  env = {
    KC_HOSTNAME                           = "http://localhost:${local.host_ports.keycloak}"
    KC_HOSTNAME_BACKCHANNEL_DYNAMIC       = "true"
    KC_HEALTH_ENABLED                     = "true"
    KC_METRICS_ENABLED                    = "true"
    KEYCLOAK_PLAYER_ACCESS_TOKEN_LIFESPAN = var.keycloak_player_access_token_lifespan
    KEYCLOAK_PLAYER_REFRESH_IDLE          = var.keycloak_player_refresh_idle
    KEYCLOAK_PLAYER_REFRESH_MAX           = var.keycloak_player_refresh_max
    # The memory of the JVM, as deploy/compose/compose.yaml gives it and for
    # the reason written there: the defaults outgrow the limit of 1 GiB.
    JAVA_OPTS_KC_HEAP = "-Xms384m -Xmx384m"
    JAVA_OPTS_APPEND  = "-XX:MaxMetaspaceSize=208m -XX:ReservedCodeCacheSize=112m -XX:MaxDirectMemorySize=64m"
  }
  secret_env = {
    KC_BOOTSTRAP_ADMIN_USERNAME       = var.keycloak_admin_user
    KC_BOOTSTRAP_ADMIN_PASSWORD       = var.keycloak_admin_password
    KEYCLOAK_TEST_USER_PASSWORD       = var.keycloak_test_user_password
    KEYCLOAK_LOAD_CLIENT_SECRET       = var.keycloak_load_client_secret
    KEYCLOAK_BFF_ADMIN_CLIENT_SECRET  = var.keycloak_bff_admin_client_secret
    KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET = var.keycloak_bff_signin_client_secret
    KEYCLOAK_BFF_STAFF_CLIENT_SECRET  = var.keycloak_bff_staff_client_secret
  }
  ports      = { http = local.ports.keycloak, management = 9000 }
  node_ports = { http = local.node_ports.keycloak }
  probe      = { port = 9000, http_path = "/health/ready", startup_seconds = 300 }
  resources  = local.resources.data.keycloak

  # Development mode keeps its database and its build in the directory of
  # the image.
  read_only_root = false
}

module "observability" {
  source = "../../../modules/observability"

  namespace     = local.namespaces.observability
  chart_version = "96.8.2"
  images = {
    loki           = local.images.loki
    tempo          = local.images.tempo
    otel_collector = local.images.otel_collector
    pyroscope      = local.images.pyroscope
  }

  # Six hours, as long as the broker of the compose stand keeps its records;
  # a scrape every five seconds, as on the compose stand.
  retention       = "6h"
  scrape_interval = "5s"

  trace_sampling = {
    decision_wait     = var.trace_sampling_decision_wait
    slow_threshold_ms = var.trace_sampling_slow_threshold_ms
    rest_percent      = var.trace_sampling_rest_percent
  }
  grafana_admin = {
    user     = var.grafana_admin_user
    password = var.grafana_admin_password
  }
  telegram_bot_token = var.telegram_bot_token
  telegram_chat_id   = var.telegram_chat_id
  node_ports = {
    prometheus   = local.node_ports.prometheus
    alertmanager = local.node_ports.alertmanager
    grafana      = local.node_ports.grafana
  }
  resources = local.resources.observability
}
