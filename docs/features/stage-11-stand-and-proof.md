---
id: RM-0011
class: spec
status: draft
title: "Этап 11. Стенд и доказательства"
parent: MEC-INFRA
scope: [platform]
release: proof
priority: must
estimate: 20-30
date: "2026-12-09"
links:
  depends_on: [RM-0010]
---

# Этап 11. Стенд и доказательства

## Зачем

Правило проекта доказывается числами и сценариями отказа, а не утверждением. Самый ненадёжный по оценке этап: Terraform с операторами отлаживается только на живом кластере.

## Что входит

- Terraform в три слоя: kind, операторы Kafka и PostgreSQL, Redis, Keycloak, стек наблюдаемости, сервисы (MEC-INFRA).
- Пять дашбордов и алерты из MEC-OBSERVABILITY, уведомления через Alertmanager.
- Нагрузка k6: цели, найденный предел, узкое место; эксперимент с 1, 2 и 4 репликами wallet-service (MEC-SCALING).
- Сценарии отказа: убить consumer между обработкой и коммитом offset, остановить relay, остановить Kafka, остановить wallet-service, остановить realtime-service.

## Не входит

Облачный стенд.

## Опирается на

MEC-INFRA, MEC-OBSERVABILITY, MEC-SCALING, PRA-ENG-STABILITY.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): Три слоя Terraform; операторы Strimzi и CloudNativePG.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### `make infra-up` поднимает kind со всем стеком {#AC-01 done=false}

`make infra-up` поднимает kind со всем стеком.

### Дашборды и алерты создаются из Terraform {#AC-02 done=false}

Пять дашбордов и алерты создаются из Terraform.

### Нагрузочный отчёт в README {#AC-03 done=false}

В README есть нагрузочный отчёт k6 с найденным пределом и узким местом.

### Сценарии отказа в README {#AC-04 done=false}

В README есть описание каждого сценария отказа с результатом: что видит клиент, какой алерт пришёл и что стало с деньгами.

## Реализация

Заполняется после реализации: ссылка на pull request и тесты критериев.
