---
id: MEC-CONTRACTS
rev: 3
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

Все контракты gRPC и Kafka описываются в `proto/` и проверяются `buf lint` и `buf breaking`; типы генерируются в `gen/` для обеих сторон. Сгенерированный код в git не хранится: он генерируется перед сборкой (DEC-100041). Имена ниже окончательные; состав полей задают сами файлы контрактов, этот узел его не повторяет.

У каждого домена свой пакет `pocketbook.<домен>.v1` в каталоге `proto/pocketbook/<домен>/v1/`: `common` (конверт, исход), `feed`, `line`, `player`, `bet`, `wallet`, `settlement`. События домена описаны в его `events.proto`, сервисы `WalletService` и `PlayerService` — в своих файлах, у каждого метода свои сообщения запроса и ответа (DEC-100043). Суммы, коэффициенты и лимиты записаны строками с десятичной записью, полей `float` и `double` в контрактах нет (DEC-100044). Версии начинаются с 1: ноль в `entity_version` конверта значит, что версия не задана, ноль в `result_version` сообщения `Bet` — что результат к ставке не применён. Пустая строка у суммы или лимита значит, что значения нет; ноль записывается строкой `"0"` (DEC-100053).

## gRPC из BFF

| Сервис | Методы |
| --- | --- |
| wallet-service | `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`, `GetBalance`, `Deposit` |
| player-service | `Register`, `GetProfile`, `SetLimits`, `SubmitKyc`, `Erase` |

У line-service, settlement-service и realtime-service gRPC нет. Каждый вызов несёт `brand_id` и `player_id`, контекст трейса едет в метаданных. Оба — поля запроса, а не метаданные; в `GetBet`, `ListBets` и `VoidBet` `player_id` пуст, когда BFF действует за сотрудника, и сервис тогда фильтрует по бренду (DEC-100044).

`PlaceBet` отвечает одним из двух: ставка принята — в ответе ставка и баланс; отказ — в ответе код из MEC-BET-PLACEMENT, а при `ODDS_CHANGED` и текущий коэффициент. Отказ по бизнес-правилу — обычный ответ, а не ошибка; конфликт ключа идемпотентности и сбои возвращаются статусом gRPC (DEC-100044).

## События Kafka

| Топик | Событие | Ключевые поля |
| --- | --- | --- |
| `feed.odds` | `OddsReceived` | `event_id`, `market_id`, `selection_id`, сырой коэффициент; версия фида — в конверте |
| `feed.results` | `ResultReported` | `event_id`, `market_id`, исходы с результатом `win`, `lose` или `void`; версия результата — в конверте |
| `line.odds` | `LineUpdated` | `selection_id`, `event_id`, `market_id`, коэффициент, статус рынка; `version` — в конверте |
| `player.events` | `PlayerUpdated` | `player_id`, статус, валюта, лимиты, признак удаления; `brand_id` и `version` — в конверте |
| `bet.events` | `BetAccepted` | `bet_id`, `player_id`, исходы с коэффициентом и его версией, сумма, валюта |
| `bet.events` | `BetSettlementApplied`, `BetVoided` | `bet_id`, исход, выплата, `result_version` |
| `wallet.events` | `BalanceChanged` | `player_id`, валюта, доступно, в холде, `ledger_tx_id`, причина |
| `settlement.events` | `BetSettled` | `bet_id`, `player_id`, исход, целевая выплата, `result_version` |

## Конверт

У каждого события общий конверт, он же его первое поле: `event_id` (UUID v7), версия сущности `entity_version`, `brand_id`, время `occurred_at`. `traceparent` едет в заголовках Kafka. Персональных данных в событиях нет.

Версия сущности — версия того, о чём событие: `version` у `LineUpdated` и `PlayerUpdated`, версия фида у `OddsReceived`, версия результата у `ResultReported`. Второго поля с версией у события нет, `brand_id` событие тоже не повторяет. `result_version` в событиях ставки и расчёта — ссылка на результат, отдельное поле. Своей версии у ставки и баланса пока нет: её задаёт этап, который пишет событие (RM-0005, RM-0009), до тех пор потребитель на неё не опирается (DEC-100044). У событий фида и линии — `OddsReceived`, `ResultReported`, `LineUpdated` — `brand_id` конверта пуст: фид и линия общие для всех брендов, и общий код не требует бренда у каждого события (DEC-100047).

Каждое событие — отдельное сообщение. Какое событие в сообщении, говорит заголовок Kafka `event-type`: в нём полное имя сообщения, например `pocketbook.bet.v1.BetAccepted`. Сообщение без заголовка разобрать нельзя; ставит заголовок отправитель, это работа этапа общих пакетов RM-0004 (DEC-100040).

## Совместимость

Поля только добавляются, номера не переиспользуются; `buf breaking` в CI не пропускает несовместимое изменение (RULE-TYPED-CONTRACTS). Контракт события проекции описан в MEC-PROJECTIONS, протокол WebSocket — в MEC-REALTIME, REST — в MEC-BFF.
