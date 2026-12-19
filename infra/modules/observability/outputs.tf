output "traces_endpoint" {
  description = "Where a service sends its spans: the OTLP/HTTP receiver of the Collector."
  value       = "http://${module.otel_collector.address}:${local.collector_port}/v1/traces"
}

output "profiles_address" {
  description = "Where a service pushes its profiles: Pyroscope."
  value       = "http://${module.pyroscope.address}:${local.pyroscope_port}"
}

output "pyroscope_port" {
  description = "The port of Pyroscope, where the services push their profiles."
  value       = local.pyroscope_port
}

output "collector_port" {
  description = "The port of the OTLP/HTTP receiver of the Collector."
  value       = local.collector_port
}
