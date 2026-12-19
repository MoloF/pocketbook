output "bootstrap_servers" {
  description = "Address the clients inside the cluster start from: the bootstrap Service Strimzi creates, at the SCRAM listener."
  value       = "${var.name}-kafka-bootstrap.${var.namespace}.svc:9092"
}
