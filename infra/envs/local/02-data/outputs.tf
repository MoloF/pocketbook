output "kafka_bootstrap_servers" {
  description = "Address the Kafka clients inside the cluster start from, at the SCRAM listener."
  value       = module.kafka.bootstrap_servers
}

output "postgres_host" {
  description = "Address of PostgreSQL inside the cluster."
  value       = module.postgres.host
}
