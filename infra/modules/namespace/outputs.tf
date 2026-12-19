output "name" {
  description = "Name of the namespace, known once it exists: a reference to it orders a resource after the namespace."
  value       = kubernetes_namespace_v1.this.metadata[0].name
}
