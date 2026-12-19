# Third layer of the full stand: the topics and the users of Kafka, and the
# processes of Pocketbook, a release of deploy/helm/service each, in the
# namespace pocketbook. The run of a process is the one the load harness
# gives it on the compose stand (load/soak/chain), with the addresses of the
# cluster.

locals {
  platform = data.terraform_remote_state.platform.outputs
  data     = data.terraform_remote_state.data.outputs
  stand    = yamldecode(file("${path.module}/../../../stand.yaml"))

  namespace = local.platform.namespaces.pocketbook

  # The ports of what the processes reach in the namespace data, for their
  # addresses here and for the NetworkPolicies (network.tf). PostgreSQL
  # itself only the host reaches, for the migrations.
  data_ports     = { for name in ["pgbouncer", "kafka", "redis", "keycloak"] : name => local.data.ports[name] }
  postgres_port  = local.data.ports.postgres
  collector_port = local.data.ports.collector
  pyroscope_port = local.data.ports.pyroscope

  kafka     = local.data.kafka_bootstrap_servers
  pgbouncer = "${local.data.pgbouncer_host}:${local.data_ports.pgbouncer}"
  redis     = "${local.data.redis_host}:${local.data_ports.redis}"

  # The services reach Keycloak at its Service, the back channel; the
  # browser at the port of the host, which the tokens name as their issuer.
  realm          = "realms/pocketbook"
  keycloak       = "http://${local.data.keycloak_host}:${local.data_ports.keycloak}"
  keycloak_front = "http://localhost:${local.platform.host_ports.keycloak}"

  # The connection string of a role to an alias of PgBouncer.
  dsn = {
    for alias, role in {
      wallet            = { user = "wallet", password = var.wallet_postgres_password }
      wallet_worker     = { user = "wallet", password = var.wallet_postgres_password }
      wallet_settlement = { user = "wallet", password = var.wallet_postgres_password }
      settlement        = { user = "settlement", password = var.settlement_postgres_password }
      player            = { user = "player", password = var.player_postgres_password }
    } : alias => "postgres://${role.user}:${urlencode(role.password)}@${local.pgbouncer}/${alias}?sslmode=disable"
  }

  # Every secret of every release, by the variable it reaches its process
  # as; a release names the ones it gets.
  secrets = {
    WALLET_POSTGRES_DSN               = local.dsn.wallet
    WALLET_WORKER_POSTGRES_DSN        = local.dsn.wallet_worker
    WALLET_SETTLEMENT_POSTGRES_DSN    = local.dsn.wallet_settlement
    SETTLEMENT_POSTGRES_DSN           = local.dsn.settlement
    PLAYER_POSTGRES_DSN               = local.dsn.player
    WALLET_KAFKA_SASL_PASSWORD        = module.kafka_access.passwords.wallet
    SETTLEMENT_KAFKA_SASL_PASSWORD    = module.kafka_access.passwords.settlement
    LINE_KAFKA_SASL_PASSWORD          = module.kafka_access.passwords.line
    FEED_KAFKA_SASL_PASSWORD          = module.kafka_access.passwords["feed-simulator"]
    PLAYER_KAFKA_SASL_PASSWORD        = module.kafka_access.passwords.player
    REALTIME_KAFKA_SASL_PASSWORD      = module.kafka_access.passwords.realtime
    LINE_REDIS_PASSWORD               = var.line_redis_password
    BFF_REDIS_PASSWORD                = var.bff_redis_password
    KEYCLOAK_BFF_ADMIN_CLIENT_SECRET  = var.keycloak_bff_admin_client_secret
    KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET = var.keycloak_bff_signin_client_secret
    KEYCLOAK_BFF_STAFF_CLIENT_SECRET  = var.keycloak_bff_staff_client_secret
    PLAYER_MASTER_KEY                 = var.player_master_key
    PLAYER_BLIND_INDEX_KEY            = var.player_blind_index_key
    REALTIME_TICKET_KEY               = var.realtime_ticket_key
  }

  # A Go service exports its spans to the Collector, pushes its profiles to
  # Pyroscope and keeps its heap under GOMEMLIMIT of infra/stand.yaml.
  telemetry = {
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT = local.data.traces_endpoint
    PYROSCOPE_SERVER_ADDRESS           = local.data.profiles_address
  }

  # The ports of the processes, from the table.
  ports = { for name, workload in local.stand.workloads.pocketbook : name => try(workload.ports, {}) }

  # The processes: the port of /healthz and /metrics, their variables and
  # the names of their secrets. Every address listens on all interfaces of
  # the pod; the Services and the NetworkPolicies decide who reaches it.
  releases = {
    wallet = {
      admin    = "http"
      replicas = var.wallet_replicas
      headless = ["grpc"]
      env = merge(local.telemetry, {
        WALLET_HTTP_ADDR           = "0.0.0.0:${local.ports.wallet.http}"
        WALLET_GRPC_ADDR           = "0.0.0.0:${local.ports.wallet.grpc}"
        WALLET_KAFKA_BROKERS       = local.kafka
        WALLET_KAFKA_SASL_USERNAME = "wallet"
      })
      secrets = ["WALLET_POSTGRES_DSN", "WALLET_WORKER_POSTGRES_DSN", "WALLET_SETTLEMENT_POSTGRES_DSN", "WALLET_KAFKA_SASL_PASSWORD"]
    }
    settlement = {
      admin = "admin"
      env = merge(local.telemetry, {
        SETTLEMENT_ADMIN_ADDR          = "0.0.0.0:${local.ports.settlement.admin}"
        SETTLEMENT_KAFKA_BROKERS       = local.kafka
        SETTLEMENT_KAFKA_SASL_USERNAME = "settlement"
      })
      secrets = ["SETTLEMENT_POSTGRES_DSN", "SETTLEMENT_KAFKA_SASL_PASSWORD"]
    }
    line = {
      admin = "http"
      env = merge(local.telemetry, {
        LINE_HTTP_ADDR           = "0.0.0.0:${local.ports.line.http}"
        LINE_KAFKA_BROKERS       = local.kafka
        LINE_KAFKA_SASL_USERNAME = "line"
        LINE_REDIS_ADDR          = local.redis
        # The names fit the 64 MiB of the shared Redis for six hours, as on
        # the compose stand (.env.example).
        LINE_NAMES_TTL = "6h"
      })
      secrets = ["LINE_REDIS_PASSWORD", "LINE_KAFKA_SASL_PASSWORD"]
    }
    feed-simulator = {
      admin = "http"
      env = merge(local.telemetry, {
        FEED_HTTP_ADDR           = "0.0.0.0:${local.ports["feed-simulator"].http}"
        FEED_SEED                = var.feed_seed
        FEED_KAFKA_BROKERS       = local.kafka
        FEED_KAFKA_SASL_USERNAME = "feed-simulator"
      })
      secrets = ["FEED_KAFKA_SASL_PASSWORD"]
    }
    player = {
      admin    = "admin"
      headless = ["grpc"]
      env = merge(local.telemetry, {
        PLAYER_ADMIN_ADDR          = "0.0.0.0:${local.ports.player.admin}"
        PLAYER_GRPC_ADDR           = "0.0.0.0:${local.ports.player.grpc}"
        PLAYER_KAFKA_BROKERS       = local.kafka
        PLAYER_KAFKA_SASL_USERNAME = "player"
      })
      secrets = ["PLAYER_POSTGRES_DSN", "PLAYER_MASTER_KEY", "PLAYER_BLIND_INDEX_KEY", "PLAYER_KAFKA_SASL_PASSWORD"]
    }
    realtime = {
      admin = "admin"
      env = merge(local.telemetry, {
        REALTIME_HTTP_ADDR           = "0.0.0.0:${local.ports.realtime.http}"
        REALTIME_ADMIN_ADDR          = "0.0.0.0:${local.ports.realtime.admin}"
        REALTIME_KAFKA_BROKERS       = local.kafka
        REALTIME_KAFKA_SASL_USERNAME = "realtime"
        REALTIME_ALLOWED_ORIGINS     = var.realtime_allowed_origins
      })
      secrets = ["REALTIME_TICKET_KEY", "REALTIME_KAFKA_SASL_PASSWORD"]
    }
    bff = {
      admin = "admin"
      env = merge(local.telemetry, {
        BFF_HTTP_ADDR  = "0.0.0.0:${local.ports.bff.http}"
        BFF_ADMIN_ADDR = "0.0.0.0:${local.ports.bff.admin}"
        BFF_PROFILE    = "dev"
        # One address per replica, which BFF calls in turn.
        BFF_WALLET_GRPC_ADDR    = "wallet-pods:${local.ports.wallet.grpc}"
        BFF_PLAYER_GRPC_ADDR    = "player-pods:${local.ports.player.grpc}"
        BFF_REDIS_ADDR          = local.redis
        BFF_OIDC_ISSUER         = "${local.keycloak_front}/${local.realm}"
        BFF_JWKS_URL            = "${local.keycloak}/${local.realm}/protocol/openid-connect/certs"
        BFF_KEYCLOAK_TOKEN_URL  = "${local.keycloak}/${local.realm}/protocol/openid-connect/token"
        BFF_KEYCLOAK_ADMIN_URL  = "${local.keycloak}/admin/${local.realm}"
        BFF_KEYCLOAK_AUTH_URL   = "${local.keycloak_front}/${local.realm}/protocol/openid-connect/auth"
        BFF_KEYCLOAK_LOGOUT_URL = "${local.keycloak_front}/${local.realm}/protocol/openid-connect/logout"
        # The requests come through web-proxy, from an address of the
        # network of the pods: BFF takes the client's from X-Forwarded-For.
        BFF_TRUSTED_PROXIES = local.pod_network
        # k6 and the players of a run sign in from the one address of their
        # pod; the limit of an address is tested in internal/bff.
        BFF_IP_RATE_LIMIT_PER_SECOND = "1000"
      })
      secrets = [
        "KEYCLOAK_BFF_ADMIN_CLIENT_SECRET", "KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET", "KEYCLOAK_BFF_STAFF_CLIENT_SECRET",
        "BFF_REDIS_PASSWORD", "REALTIME_TICKET_KEY",
      ]
    }
    site = {
      admin = "admin"
      env = {
        SITE_HTTP_ADDR     = "0.0.0.0:${local.ports.site.http}"
        SITE_ADMIN_ADDR    = "0.0.0.0:${local.ports.site.admin}"
        SITE_BFF_URL       = "http://bff:${local.ports.bff.http}"
        SITE_DEMO_DEPOSITS = "true"
      }
      secrets = []
    }
    web-proxy = {
      node_ports = { http = local.platform.node_ports.web_proxy }
      admin      = "http"
      env        = {}
      secrets    = []
      # nginx writes its temporary files there, and its pid to /tmp.
      writable_dirs = ["/var/cache/nginx"]
      metrics       = false
    }
  }

  # The releases with their ports from the table.
  processes = { for name, release in local.releases : name => merge(release, { ports = local.ports[name] }) }

  # The pod network of kind, which web-proxy's connections come from.
  pod_network = "10.244.0.0/16"
}

module "kafka_access" {
  source = "../../../modules/kafka-access"

  namespace  = local.platform.namespaces.data
  cluster    = "kafka"
  partitions = local.stand.kafka.partitions
  topics     = local.stand.kafka.topics
  users      = local.stand.kafka.users
  quotas     = local.stand.kafka.quotas
}

resource "kubernetes_secret_v1" "release" {
  for_each = local.processes

  metadata {
    name      = "${each.key}-env"
    namespace = local.namespace
  }

  data = { for name in each.value.secrets : name => local.secrets[name] }
}

locals {
  # The values of the chart for every release.
  values = {
    for name, process in local.processes : name => yamlencode({
      image     = "pocketbook/${name}:${var.image_tag}"
      replicas  = try(process.replicas, 1)
      rolls     = try(local.stand.workloads.pocketbook[name].rolls, false)
      ports     = process.ports
      nodePorts = try(process.node_ports, {})
      headless  = try(process.headless, [])

      # A Go service keeps its heap below its limit; the others have no
      # GOMEMLIMIT in the table.
      env = merge(process.env, try({ GOMEMLIMIT = local.stand.workloads.pocketbook[name].gomemlimit }, {}))

      secretName     = kubernetes_secret_v1.release[name].metadata[0].name
      secretEnv      = process.secrets
      secretChecksum = nonsensitive(sha256(jsonencode(kubernetes_secret_v1.release[name].data)))

      resources = {
        requests = local.stand.workloads.pocketbook[name].requests
        limits   = local.stand.workloads.pocketbook[name].limits
      }

      # The root of a container is read-only; the watchdogs write their
      # stack dumps to /tmp.
      writableDirs = concat(["/tmp"], try(process.writable_dirs, []))
      probe        = { path = "/healthz", port = process.admin }
      metricsPort  = try(process.metrics, true) ? process.admin : ""
    })
  }
}

resource "helm_release" "release" {
  for_each = { for name, values in local.values : name => values if name != "web-proxy" }

  name      = each.key
  namespace = local.namespace
  chart     = "${path.module}/../../../../deploy/helm/service"
  timeout   = 600
  values    = [each.value]

  depends_on = [module.kafka_access]
}

# nginx resolves its upstreams (deploy/kind/web-proxy/upstreams.conf) once,
# when it starts, and stops when one has no address: web-proxy comes after
# the Services of the other releases.
resource "helm_release" "web_proxy" {
  name      = "web-proxy"
  namespace = local.namespace
  chart     = "${path.module}/../../../../deploy/helm/service"
  timeout   = 600
  values    = [local.values["web-proxy"]]

  depends_on = [helm_release.release]
}

# The alerts and the dashboards of the stand. The rules come once the
# processes run: a rule loaded before them would find no target and fire.
module "alerting" {
  source = "../../../modules/alerting"

  namespace      = local.platform.namespaces.observability
  rules_file     = "${path.module}/../../../alerts/rules.yaml"
  dashboards_dir = "${path.module}/../../../dashboards"

  depends_on = [helm_release.release, helm_release.web_proxy]
}

# Prometheus scrapes the instance of PostgreSQL at the port of metrics
# CloudNativePG gives it: its connections and transactions, on the
# dashboard of the services.
resource "kubernetes_manifest" "postgres_metrics" {
  manifest = {
    apiVersion = "monitoring.coreos.com/v1"
    kind       = "PodMonitor"

    metadata = {
      name      = "postgres"
      namespace = local.platform.namespaces.data
    }

    spec = {
      selector = {
        matchLabels = { "cnpg.io/podRole" = "instance" }
      }
      podMetricsEndpoints = [{ port = "metrics" }]
    }
  }
}
