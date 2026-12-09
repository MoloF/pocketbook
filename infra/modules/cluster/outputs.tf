output "name" {
  description = "Name of the kind cluster."
  value       = kind_cluster.this.name
}

output "endpoint" {
  description = "Address of the Kubernetes API server, as reached from the host."
  value       = kind_cluster.this.endpoint
}

output "kubeconfig_path" {
  description = "File that holds the kubeconfig of the cluster."
  value       = kind_cluster.this.kubeconfig_path
}
