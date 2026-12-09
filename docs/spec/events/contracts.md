---
id: MEC-CONTRACTS
class: canon
tier: 2
title: "Контракты"
parent: DOM-EVENTS
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-KAFKA]
---

# Контракты

Все контракты gRPC и Kafka описываются в `proto/` и проверяются `buf lint` и `buf breaking`; типы генерируются в `gen/` для обеих сторон. Имена ниже окончательные, состав полей уточняется на этапе RM-0002.

## gRPC из BFF

| Сервис | Методы |
| --- | --- |
| wallet-service | `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`, `GetBalance`, `Deposit` |
| player-service | `Register`, `GetProfile`, `SetLimits`, `SubmitKyc`, `Erase` |

У line-service, settlement-service и realtime-service gRPC нет. Каждый вызов несёт `brand_id` и `player_id`, контекст трейса едет в метаданных.

## События Kafka

| Топик | Событие | Ключевые поля |
| --- | --- | --- |
| `feed.odds` | `OddsReceived` | `event_id`, `market_id`, `selection_id`, сырой коэффициент, версия фида |
| `feed.results` | `ResultReported` | `event_id`, `market_id`, исходы с результатом `win`, `lose` или `void`, `result_version` |
| `line.odds` | `LineUpdated` | `selection_id`, `event_id`, `market_id`, коэффициент, `version`, статус рынка |
| `player.events` | `PlayerUpdated` | `player_id`, `brand_id`, статус, валюта, лимиты, `version`, признак удаления |
| `bet.events` | `BetAccepted` | `bet_id`, `player_id`, исходы с коэффициентом и его версией, сумма, валюта |
| `bet.events` | `BetSettlementApplied`, `BetVoided` | `bet_id`, исход, выплата, `result_version` |
| `wallet.events` | `BalanceChanged` | `player_id`, валюта, доступно, в холде, `ledger_tx_id`, причина |
| `settlement.events` | `BetSettled` | `bet_id`, `player_id`, исход, целевая выплата, `result_version` |

## Конверт

У каждого события общий конверт: `event_id` (UUID v7), версия сущности, `brand_id`, время. `traceparent` едет в заголовках Kafka. Персональных данных в событиях нет.

## Совместимость

Поля только добавляются, номера не переиспользуются; `buf breaking` в CI не пропускает несовместимое изменение (RULE-TYPED-CONTRACTS). Контракт события проекции описан в MEC-PROJECTIONS, протокол WebSocket — в MEC-REALTIME, REST — в MEC-BFF.
