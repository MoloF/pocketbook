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

output "cluster_ca_certificate" {
  description = "Certificate of the authority that signed the API server's, PEM."
  value       = kind_cluster.this.cluster_ca_certificate
}

output "client_certificate" {
  description = "Certificate of the cluster administrator, PEM."
  value       = kind_cluster.this.client_certificate
}

output "client_key" {
  description = "Private key of the cluster administrator, PEM."
  value       = kind_cluster.this.client_key
  sensitive   = true
}
