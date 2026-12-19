variable "namespace" {
  description = "Namespace of the observability of the stand."
  type        = string
}

variable "chart_version" {
  description = "Version of the chart kube-prometheus-stack."
  type        = string
}

variable "images" {
  description = "Images of Loki, Tempo, the Collector and Pyroscope, those compose.yaml names."
  type = object({
    loki           = string
    tempo          = string
    otel_collector = string
    pyroscope      = string
  })
}

variable "retention" {
  description = "How long Prometheus keeps what it scrapes."
  type        = string
}

variable "scrape_interval" {
  description = "How often Prometheus scrapes its targets and evaluates its rules."
  type        = string
}

variable "trace_sampling" {
  description = "Tail sampling of the Collector, the values of .env: how long it waits for a trace, the threshold of a slow one, and the share of the rest it keeps."
  type = object({
    decision_wait     = string
    slow_threshold_ms = string
    rest_percent      = string
  })
}

variable "grafana_admin" {
  description = "Account of the administrator of Grafana, the values of .env."
  type = object({
    user     = string
    password = string
  })
  sensitive = true
}

variable "telegram_bot_token" {
  description = "Token of the bot of Telegram that Alertmanager sends the alerts with; empty sends them to no one."
  type        = string
  sensitive   = true
}

variable "telegram_chat_id" {
  description = "Chat of Telegram the alerts go to, a number; empty when there is no bot."
  type        = string

  validation {
    condition     = (var.telegram_chat_id == "") == (var.telegram_bot_token == "") && (var.telegram_chat_id == "" || can(tonumber(var.telegram_chat_id)))
    error_message = "TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID come together or not at all, and the chat is a number."
  }
}

variable "node_ports" {
  description = "Node ports of Prometheus, Alertmanager and Grafana, which ports of the host lead to."
  type = object({
    prometheus   = number
    alertmanager = number
    grafana      = number
  })
}

variable "resources" {
  description = "Requests and limits by workload, the rows of infra/stand.yaml for the namespace observability, and the GOMEMLIMIT of a Go process that has one."
  type = map(object({
    requests   = object({ cpu = string, memory = string })
    limits     = object({ cpu = string, memory = string })
    gomemlimit = optional(string)
  }))
}
