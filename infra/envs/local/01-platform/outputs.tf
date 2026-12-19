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

output "namespaces" {
  description = "Names of the namespaces of the stand, by what lives there: operators, data, observability, pocketbook."
  value       = { for key, namespace in module.namespace : key => namespace.name }
}

output "node_ports" {
  description = "Node port each published port of the host leads to, by the same names as host_ports: a NodePort Service of that number answers there."
  value       = local.node_ports
}

output "host_ports" {
  description = "Ports of 127.0.0.1 on the host the stand publishes, by what answers there."
  value       = var.host_ports
}
