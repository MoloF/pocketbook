---
id: MEC-INFRA
rev: 2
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

- docker-compose остаётся для быстрого цикла разработки одного сервиса: `make up` поднимает PostgreSQL, Kafka, Redis, Keycloak, Collector, Prometheus, Grafana, Loki и Tempo, объявляет топики и применяет миграции. Terraform нужен для полного стенда, нагрузки и демо.
- Топики стенда docker-compose объявлены, авто-создание у брокера выключено. `make up` запускает в контейнере брокера сценарий `deploy/compose/kafka/topics.sh`: он создаёт семь топиков таблицы MEC-KAFKA и сверяет у каждого число партиций и политику очистки; повторный запуск создаёт только недостающее. DLQ-топиков в списке нет: каждый приходит с первым потребителем, которому он нужен (DEC-100042, DEC-100098).
- Сценарий `deploy/compose/postgres/init.sh` создаёт роль и схему сервиса и задаёт роли `search_path` на её схему: так таблицы общих пакетов попадают в схему сервиса (MEC-PACKAGES).
- PostgreSQL стенда docker-compose работает с `fsync=off`. Ответ на commit по-прежнему приходит после записи журнала, поэтому убийство процесса или контейнера PostgreSQL подтверждённых данных не теряет. Теряет их только падение самой виртуальной машины или отключение питания: этого стенд не проверяет, а его база одноразовая. Настройка действует и в CI, и в контейнерах тестов. Стенд доказывает стойкость к падению процессов, а не к отключению питания. Причина настройки: диск ноутбука не успевал за сбросами журнала из виртуальной машины Docker, и выдержка замирала (DEC-100101).
- Число партиций, фактор репликации, пороги алертов и число реплик сервисов вынесены в переменные. Эксперимент «1, 2, 4 реплики» делается сменой одного значения.
- В CI: `terraform fmt -check`, `terraform validate`, tflint.
- Локальное состояние Terraform лежит в `.gitignore`.
- Версии провайдеров и чартов зафиксированы и сверяются с текущей документацией: API операторов меняется от релиза к релизу.
