---
id: RM-0007
class: spec
status: draft
title: "Этап 7. BFF"
parent: MEC-BFF
scope: [edge]
release: bet-path
priority: must
estimate: 8-10
date: "2026-12-09"
links:
  depends_on: [RM-0006]
---

# Этап 7. BFF

## Зачем

После этого этапа ставка проходит путь от REST-запроса до проводки в ledger: первый релиз плана закрыт.

## Что входит

- REST из MEC-BFF; проверка JWT Keycloak через go-oidc; таблица «роль → разрешённые операции».
- Чтение каталога из Redis, лимит запросов, выдача билетов для realtime-service.
- Realm Keycloak стенда: клиент BFF, роли, два бренда, тестовые пользователи.

## Не входит

Kafka в BFF, бизнес-правила и кэш баланса: их в BFF нет никогда (RULE-BFF-NO-KAFKA).

## Опирается на

MEC-BFF, MEC-CONTRACTS, MEC-ARCH-RULES.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): BFF: REST, JWT и роли, gRPC, Redis. Keycloak как провайдер входа.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Отказы доступа различаются {#AC-01 done=false}

Запрос без токена получает 401, без права 403, сверх лимита 429.

### Один трейс от REST до ledger {#AC-02 done=false}

`POST /bets` проходит до ledger одним трейсом.

### Билет подписан и живёт 30 секунд {#AC-03 done=false}

Билет realtime подписан; через 30 секунд он не принимается.

### В BFF нет клиента Kafka {#AC-04 done=false}

Линтер импортов подтверждает, что в BFF нет клиента Kafka.

## Реализация

Заполняется после реализации: ссылка на pull request и тесты критериев.
