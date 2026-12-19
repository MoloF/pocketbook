output "kafka_bootstrap_servers" {
  description = "Address the Kafka clients inside the cluster start from, at the SCRAM listener."
  value       = module.kafka.bootstrap_servers
}

output "postgres_host" {
  description = "Address of PostgreSQL inside the cluster."
  value       = module.postgres.host
}

output "pgbouncer_host" {
  description = "Address of PgBouncer inside the cluster, which the services connect to."
  value       = module.pgbouncer.address
}

output "redis_host" {
  description = "Address of Redis inside the cluster."
  value       = module.redis.address
}

output "keycloak_host" {
  description = "Address of Keycloak inside the cluster: the back channel of the services."
  value       = module.keycloak.address
}

output "traces_endpoint" {
  description = "Where a service sends its spans: the Collector."
  value       = module.observability.traces_endpoint
}
