output "host" {
  description = "Address of PostgreSQL inside the cluster: the Service postgres, which leads to the primary."
  value       = "${kubernetes_service_v1.postgres.metadata[0].name}.${var.namespace}.svc"
}

output "port" {
  description = "The port of PostgreSQL on the Service postgres."
  value       = local.port
}
