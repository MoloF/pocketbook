output "traces_endpoint" {
  description = "Where a service sends its spans: the OTLP/HTTP receiver of the Collector."
  value       = "http://${module.otel_collector.address}:${local.collector_port}/v1/traces"
}

output "collector_port" {
  description = "The port of the OTLP/HTTP receiver of the Collector."
  value       = local.collector_port
}
