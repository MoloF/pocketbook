# The accounts of the stand. make passes the values of .env, the same the
# compose stand runs with, so one set of connection strings reaches either
# stand. Nothing here has a default: a password never sits in the code.

variable "postgres_database" {
  description = "Database of the stand (POSTGRES_DB)."
  type        = string
}

variable "stand_postgres_user" {
  description = "Account of the stand in PostgreSQL (POSTGRES_USER): it reads every table and writes none."
  type        = string
}

variable "stand_postgres_password" {
  description = "Password of the account of the stand (POSTGRES_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "wallet_postgres_password" {
  description = "Password of the role of wallet-service (WALLET_POSTGRES_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "settlement_postgres_password" {
  description = "Password of the role of settlement-service (SETTLEMENT_POSTGRES_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "player_postgres_password" {
  description = "Password of the role of player-service (PLAYER_POSTGRES_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "pgbouncer_stats_password" {
  description = "Password of the console of PgBouncer (PGBOUNCER_STATS_PASSWORD)."
  type        = string
  sensitive   = true
}

# The users of Redis (deploy/compose/redis/users.acl).

variable "line_redis_password" {
  description = "Password of the Redis user of line-service (LINE_REDIS_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "line_load_redis_password" {
  description = "Password of the Redis user of the load runs (LINE_LOAD_REDIS_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "bff_redis_password" {
  description = "Password of the Redis user of BFF (BFF_REDIS_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "admin_redis_password" {
  description = "Password of the administrator of Redis (ADMIN_REDIS_PASSWORD)."
  type        = string
  sensitive   = true
}

# Keycloak and the placeholders of its realm
# (deploy/compose/keycloak/pocketbook-realm.json).

variable "keycloak_admin_user" {
  description = "Administrator of Keycloak (KEYCLOAK_ADMIN_USER)."
  type        = string
  sensitive   = true
}

variable "keycloak_admin_password" {
  description = "Password of the administrator of Keycloak (KEYCLOAK_ADMIN_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "keycloak_test_user_password" {
  description = "Password of every user of the realm (KEYCLOAK_TEST_USER_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "keycloak_load_client_secret" {
  description = "Secret of the client of the load runs (KEYCLOAK_LOAD_CLIENT_SECRET)."
  type        = string
  sensitive   = true
}

variable "keycloak_bff_admin_client_secret" {
  description = "Secret of the administrative client of BFF (KEYCLOAK_BFF_ADMIN_CLIENT_SECRET)."
  type        = string
  sensitive   = true
}

variable "keycloak_bff_signin_client_secret" {
  description = "Secret of the sign-in client of BFF (KEYCLOAK_BFF_SIGNIN_CLIENT_SECRET)."
  type        = string
  sensitive   = true
}

variable "keycloak_bff_staff_client_secret" {
  description = "Secret of the staff client of BFF (KEYCLOAK_BFF_STAFF_CLIENT_SECRET)."
  type        = string
  sensitive   = true
}

variable "keycloak_player_access_token_lifespan" {
  description = "Lifetime of the access token of a player, in seconds (KEYCLOAK_PLAYER_ACCESS_TOKEN_LIFESPAN)."
  type        = string
}

variable "keycloak_player_refresh_idle" {
  description = "Idle lifetime of the refresh token of a player, in seconds (KEYCLOAK_PLAYER_REFRESH_IDLE)."
  type        = string
}

variable "keycloak_player_refresh_max" {
  description = "Longest lifetime of the refresh token of a player, in seconds (KEYCLOAK_PLAYER_REFRESH_MAX)."
  type        = string
}

# Observability.

variable "grafana_admin_user" {
  description = "Administrator of Grafana (GRAFANA_ADMIN_USER)."
  type        = string
  sensitive   = true
}

variable "grafana_admin_password" {
  description = "Password of the administrator of Grafana (GRAFANA_ADMIN_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "telegram_bot_token" {
  description = "Token of the bot of Telegram Alertmanager sends the alerts with (TELEGRAM_BOT_TOKEN); empty sends them to no one."
  type        = string
  sensitive   = true
}

variable "telegram_chat_id" {
  description = "Chat of Telegram the alerts go to (TELEGRAM_CHAT_ID); empty without a bot."
  type        = string
}

variable "trace_sampling_decision_wait" {
  description = "How long the Collector waits for the spans of a trace (TRACE_SAMPLING_DECISION_WAIT)."
  type        = string
}

variable "trace_sampling_slow_threshold_ms" {
  description = "Duration a trace is kept as slow from, in milliseconds (TRACE_SAMPLING_SLOW_THRESHOLD_MS)."
  type        = string
}

variable "trace_sampling_rest_percent" {
  description = "Share of the other traces the Collector keeps, in percent (TRACE_SAMPLING_REST_PERCENT)."
  type        = string
}
