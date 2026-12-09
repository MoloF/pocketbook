output "cluster_name" {
  description = "Name of the kind cluster."
  value       = module.cluster.name
}

output "cluster_endpoint" {
  description = "Address of the Kubernetes API server, as reached from the host."
  value       = module.cluster.endpoint
}

output "kubeconfig_path" {
  description = "File that holds the kubeconfig of the cluster: KUBECONFIG=<this path> kubectl get nodes."
  value       = module.cluster.kubeconfig_path
}
