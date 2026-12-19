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
