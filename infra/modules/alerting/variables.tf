variable "namespace" {
  description = "Namespace of Prometheus and Grafana, where the rules and the dashboards are created."
  type        = string
}

variable "rules_file" {
  description = "File of the rules of the alerts, in the format of Prometheus: the spec of the PrometheusRule."
  type        = string
}

variable "dashboards_dir" {
  description = "Directory of the dashboards of Grafana, a JSON file each."
  type        = string
}
