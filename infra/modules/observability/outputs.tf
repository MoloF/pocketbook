output "traces_endpoint" {
  description = "Where a service sends its spans: the OTLP/HTTP receiver of the Collector."
  value       = "http://${module.otel_collector.address}:4318/v1/traces"
}
