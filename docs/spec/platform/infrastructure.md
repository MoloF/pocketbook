---
id: MEC-INFRA
class: canon
tier: 2
title: "Стенды: docker-compose и Terraform"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-OBSERVABILITY, MEC-KAFKA]
---

# Стенды: docker-compose и Terraform

Локальный стенд поднимается одной командой через docker-compose, полный стенд — в kind через Terraform. Облачный стенд вне рамок.

Одна команда `make infra-up` поднимает кластер, Kafka, PostgreSQL, Redis, стек наблюдаемости, дашборды с алертами и сами сервисы. Всё работает в kind (Kubernetes в Docker).

| Модуль | Что создаёт | Чем |
| --- | --- | --- |
| cluster | Локальный Kubernetes и NetworkPolicy: к gRPC доменных сервисов ходит только BFF | Провайдеры kind и kubernetes |
| kafka | Оператор Strimzi, кластер Kafka в режиме KRaft, топики с партициями и репликацией | Helm, манифесты `Kafka` и `KafkaTopic` |
| postgres | Оператор CloudNativePG, один инстанс; схема и роль на каждый сервис, права только на свою схему | Helm, манифест `Cluster`, провайдер postgresql |
| redis | Redis для BFF | Helm |
| identity | Keycloak: realm, клиент BFF, роли, организации-бренды, тестовые пользователи | Helm и провайдер keycloak |
| observability | Prometheus с Alertmanager, Grafana, Loki, Tempo, OpenTelemetry Collector с tail sampling | Helm: kube-prometheus-stack и чарты Grafana |
| grafana-content | Дашборды, правила алертов, канал уведомлений | Провайдер grafana; JSON дашбордов лежит в репозитории |
| secrets | Ключи шифрования PII, пароли ролей базы | Vault в dev-режиме или Kubernetes Secrets |
| apps | BFF, пять доменных сервисов, realtime-service и нагрузочный job; публичный Ingress у BFF, realtime-service и Keycloak | Helm-чарт на сервис |

```text
infra/
  modules/
    cluster/  kafka/  postgres/  redis/  identity/
    observability/  grafana-content/  secrets/  apps/
  envs/
    local/
      01-platform/    # cluster, operators, CRDs
      02-data/        # Kafka, PostgreSQL, Redis, Keycloak, observability stack
      03-workloads/   # topics, schemas, realm, dashboards, alerts, services
```

Слоёв три, и это вынужденно. Terraform проверяет манифесты кастомных ресурсов на этапе plan, а их CRD появляются только после установки операторов. Провайдеры kubernetes, helm и grafana тоже настраиваются от ресурсов, которых на первом plan ещё нет. `make infra-up` запускает три `terraform apply` подряд.

## Практика

- docker-compose остаётся для быстрого цикла разработки одного сервиса: `make up` поднимает PostgreSQL, Kafka, Redis, Keycloak, Collector, Prometheus, Grafana, Loki и Tempo. Terraform нужен для полного стенда, нагрузки и демо.
- Число партиций, фактор репликации, пороги алертов и число реплик сервисов вынесены в переменные. Эксперимент «1, 2, 4 реплики» делается сменой одного значения.
- В CI: `terraform fmt -check`, `terraform validate`, tflint.
- Локальное состояние Terraform лежит в `.gitignore`.
- Версии провайдеров и чартов зафиксированы и сверяются с текущей документацией: API операторов меняется от релиза к релизу.
