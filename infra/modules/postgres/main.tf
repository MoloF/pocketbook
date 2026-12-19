# One PostgreSQL instance run by CloudNativePG, set up as the compose stand
# sets up its own (deploy/compose/postgres/init.sh): a role and schemas per
# service, each role with a connection limit of its own, and an account of
# the stand that only reads.

locals {
  # The operator labels the instance pods with the name of their cluster and
  # with their role in it.
  cluster_name = "postgres"

  # The port of PostgreSQL, on the instance and on the Service.
  port = 5432

  roles = merge(
    { for name, role in var.service_roles : name => { connection_limit = role.connection_limit, in_roles = [] } },
    { (var.stand_account.name) = { connection_limit = var.stand_account.connection_limit, in_roles = ["pg_read_all_data"] } },
  )

  # What the managed roles of the operator cannot do: schemas and settings
  # of a role. The roles come first, without a login: a schema needs its
  # owner to exist, and the operator gives the roles their logins, passwords
  # and limits only once the instance runs.
  #
  # The operator runs this SQL once, when it creates the instance: a role
  # added to a live stand gets its login and limit, and its schema and
  # search path only from a new instance.
  #
  # The database the operator creates belongs to the account of the stand,
  # and with it the schema public and the right to create schemas. The
  # account only reads, so the database goes to the superuser.
  #
  # The operator revokes CONNECT on the database from PUBLIC: each role gets
  # it by name.
  post_init_sql = concat(
    ["ALTER DATABASE ${var.database} OWNER TO postgres"],
    flatten([
      for name, role in var.service_roles : concat(
        ["CREATE ROLE ${name}"],
        [for schema in role.schemas : "CREATE SCHEMA ${schema} AUTHORIZATION ${name}"],
        # The shared packages name no schema in their SQL: their tables land
        # in the schema named after the service, through the search path of
        # its role.
        ["ALTER ROLE ${name} SET search_path = ${name}"],
      )
    ]),
    ["GRANT CONNECT ON DATABASE ${var.database} TO ${join(", ", keys(local.roles))}"],
  )
}

resource "kubernetes_secret_v1" "role" {
  for_each = local.roles

  metadata {
    name      = "postgres-role-${each.key}"
    namespace = var.namespace
  }

  # The type and the keys the operator reads the password of a role from.
  type = "kubernetes.io/basic-auth"

  data = {
    username = each.key
    password = var.passwords[each.key]
  }
}

resource "kubernetes_manifest" "cluster" {
  manifest = {
    apiVersion = "postgresql.cnpg.io/v1"
    kind       = "Cluster"

    metadata = {
      name      = local.cluster_name
      namespace = var.namespace
    }

    spec = {
      instances = 1
      imageName = var.image

      postgresql = {
        parameters = var.parameters
      }

      bootstrap = {
        initdb = {
          database               = var.database
          owner                  = var.stand_account.name
          secret                 = { name = kubernetes_secret_v1.role[var.stand_account.name].metadata[0].name }
          postInitApplicationSQL = local.post_init_sql
        }
      }

      managed = {
        roles = [
          for name, role in local.roles : {
            name            = name
            ensure          = "present"
            login           = true
            connectionLimit = role.connection_limit
            inRoles         = role.in_roles
            passwordSecret  = { name = kubernetes_secret_v1.role[name].metadata[0].name }
          }
        ]
      }

      storage = {
        size = var.storage_size
      }

      resources = var.resources
    }
  }

  # The webhook of the operator writes every parameter it sets into the
  # resource, the defaults of the operator included: the parameters above
  # are only part of what comes back.
  computed_fields = ["metadata.annotations", "metadata.labels", "spec.postgresql.parameters"]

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
}

# The address the compose stand gives PostgreSQL, `postgres`, for the pods of
# the namespace, and its port on the host for the migrations, as a node port.
# It leads to the primary, which with one instance is the instance.
resource "kubernetes_service_v1" "postgres" {
  metadata {
    name      = "postgres"
    namespace = var.namespace
  }

  spec {
    type = "NodePort"

    selector = {
      "cnpg.io/cluster"      = local.cluster_name
      "cnpg.io/instanceRole" = "primary"
    }

    port {
      name        = "postgres"
      port        = local.port
      target_port = local.port
      node_port   = var.node_port
    }
  }

  depends_on = [kubernetes_manifest.cluster]
}
