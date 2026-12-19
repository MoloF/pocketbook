# make passes the tag of the images it built and loaded, and the values of
# .env, the same the compose stand runs with. Nothing here has a default but
# the replicas: a password never sits in the code.

variable "image_tag" {
  description = "Tag of the images of the stand, which make infra-images printed and loaded into the node."
  type        = string
}

variable "wallet_replicas" {
  description = "Replicas of wallet-service: the experiment of the load runs changes this one value."
  type        = number
  default     = 1

  validation {
    condition     = var.wallet_replicas >= 1 && var.wallet_replicas <= yamldecode(file("${path.module}/../../../stand.yaml")).workloads.pocketbook.wallet.replicas
    error_message = "wallet-service runs from 1 to the replicas of infra/stand.yaml: PgBouncer and the quota of the namespace have room for no more."
  }
}

variable "feed_seed" {
  description = "Seed of the feed of the stand (FEED_SEED)."
  type        = string
}

variable "realtime_allowed_origins" {
  description = "Origins a WebSocket of realtime-service may come from, separated by commas (REALTIME_ALLOWED_ORIGINS)."
  type        = string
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

variable "line_redis_password" {
  description = "Password of the Redis user of line-service (LINE_REDIS_PASSWORD)."
  type        = string
  sensitive   = true
}

variable "bff_redis_password" {
  description = "Password of the Redis user of BFF (BFF_REDIS_PASSWORD)."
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

variable "player_master_key" {
  description = "Master key of the personal data (PLAYER_MASTER_KEY)."
  type        = string
  sensitive   = true
}

variable "player_blind_index_key" {
  description = "Key of the blind index of the personal data (PLAYER_BLIND_INDEX_KEY)."
  type        = string
  sensitive   = true
}

variable "realtime_ticket_key" {
  description = "Key BFF signs the tickets of realtime-service with (REALTIME_TICKET_KEY)."
  type        = string
  sensitive   = true
}
