output "bootstrap_servers" {
  description = "Address the clients inside the cluster start from: the bootstrap Service Strimzi creates, at the SCRAM listener."
  value       = "${var.name}-kafka-bootstrap.${var.namespace}.svc:${local.port}"
}

output "port" {
  description = "The port of the listener of the clients, on the bootstrap Service and on the broker."
  value       = local.port
}
