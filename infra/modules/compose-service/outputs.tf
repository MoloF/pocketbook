output "address" {
  description = "Host of the service inside the cluster: its Service, with the namespace."
  value       = "${kubernetes_service_v1.this.metadata[0].name}.${var.namespace}.svc"
}
