---
id: RM-0001
class: spec
status: draft
title: "Этап 1. Каркас и наблюдаемость"
parent: DOM-PLATFORM
scope: [platform]
release: bet-path
priority: must
estimate: 6-8
date: "2026-12-09"
---

# Этап 1. Каркас и наблюдаемость

## Зачем

Каждый следующий этап пишется в готовый каркас: стенд поднимается одной командой, телеметрия есть уже в первом сервисе, а CI держит границы с первого коммита (RULE-OBSERVABILITY-FIRST).

## Что входит

- Go-модуль `github.com/MoloF/pocketbook`, раскладка каталогов по MEC-REPOSITORY и `Makefile` с девятью командами.
- `pkg/obs`: логи `slog` в JSON с `trace_id` и `span_id`, метрики Prometheus, трейсы OpenTelemetry через Collector с выборкой после завершения трейса (MEC-OBSERVABILITY).
- Пустой сервис: `/healthz`, `/metrics`, трейс на каждый запрос.
- Стенд docker-compose: PostgreSQL, Kafka, Redis, Keycloak, Collector, Prometheus, Grafana, Loki и Tempo (MEC-INFRA).
- CI: линтер с границами импортов, тесты с `-race`, buf.
- Профиль soak команды `make load` и отчёт выдержки (PRA-STAB-SOAK).

## Не входит

Бизнес-логика, таблицы и контракты событий (RM-0002). Полный стенд Terraform — этап RM-0011: здесь `make infra-up` поднимает только кластер kind.

## Опирается на

MEC-REPOSITORY, MEC-OBSERVABILITY, MEC-INFRA, PRA-ENG-WORKFLOW, PRA-ENG-STABILITY.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): Общий код и один Go-модуль на репозиторий; язык; наблюдаемость с первого дня и выборка трейсов в Collector. Политика стабильности уже записана: ADR-001.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### `make up` поднимает стенд {#AC-01 done=false}

На машине с Docker `make up` завершается с кодом 0, и контейнеры PostgreSQL, Kafka, Redis, Keycloak, OpenTelemetry Collector, Prometheus, Grafana, Loki и Tempo проходят свои проверки готовности. `make down` останавливает стенд.

### Пустой сервис отдаёт `/healthz` и метрики {#AC-02 done=false}

Тест поднимает сервис и получает 200 от `/healthz` и ответ `/metrics` в формате Prometheus.

### Трейс пустого сервиса виден в Tempo {#AC-03 done=false}

Ручная проверка. После запроса к сервису на стенде его трейс открывается в Grafana через источник Tempo.

### CI гоняет линтер, тесты и buf {#AC-04 done=false}

Workflow на pull request запускает линтер, тесты с `-race` и buf; красный шаг делает проверку PR красной.

### Команды `make` работают с первого этапа {#AC-05 done=false}

`make up`, `down`, `test`, `lint`, `proto`, `migrate`, `load`, `infra-up`, `infra-down` завершаются с кодом 0 (PRA-ENG-MAKE). На этом этапе `migrate` применяет пустой набор миграций, `infra-up` поднимает кластер kind, `infra-down` его удаляет.

### Выдержка пишет отчёт и держит бюджеты {#AC-06 done=false}

Профиль soak команды `make load` гонит пустой сервис не меньше пяти минут и пишет отчёт по PRA-STAB-SOAK с наклоном памяти по PRA-STAB-SLOPE. Превышение записанного бюджета завершает прогон ненулевым кодом.

## Реализация

Заполняется после реализации: ссылка на pull request и тесты критериев.
