---
id: RM-0011
rev: 2
class: spec
status: draft
title: "Этап 12. Стенд и доказательства"
parent: MEC-INFRA
scope: [platform]
release: proof
priority: must
estimate: 20-30
date: "2026-12-09"
links:
  depends_on: [RM-100001]
---

# Этап 12. Стенд и доказательства

## Зачем

Правило проекта доказывается числами и сценариями отказа, а не утверждением. Самый ненадёжный по оценке этап: Terraform с операторами отлаживается только на живом кластере.

До 2026-12-13 этап был одиннадцатым: владелец поставил перед ним этап сайта и back-office (RM-100001), и этот стал двенадцатым. Файл сохранил прежний путь: SpecEngine файлов не переименовывает, а ссылки на этап идут по ID.

## Что входит

- Terraform в три слоя: kind, операторы Kafka и PostgreSQL, Redis, Keycloak, стек наблюдаемости, сервисы (MEC-INFRA).
- Веб-слой в kind: сервер сайта, статика back-office и маршруты входа кластера по правилам прокси стенда — хосты брендов и back-office, `/api` в BFF, `/ws` в realtime-service (MEC-WEB).
- Пять дашбордов и алерты из MEC-OBSERVABILITY, уведомления через Alertmanager.
- Нагрузка k6: цели, найденный предел, узкое место; эксперимент с 1, 2 и 4 репликами wallet-service (MEC-SCALING).
- Сценарии отказа: убить consumer между обработкой и коммитом offset, остановить relay, остановить Kafka, остановить wallet-service, остановить realtime-service.

## Не входит

Облачный стенд.

## Опирается на

MEC-INFRA, MEC-OBSERVABILITY, MEC-SCALING, MEC-WEB, PRA-ENG-STABILITY.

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
