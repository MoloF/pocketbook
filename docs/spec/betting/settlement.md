---
id: MEC-SETTLEMENT
class: canon
tier: 2
title: "Расчёт и перерасчёт"
parent: DOM-BETTING
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-BET-STATUS, MEC-LEDGER, MEC-OUTBOX, MEC-KAFKA]
---

# Расчёт и перерасчёт

Расчёт идёт событиями через outbox и Kafka: settlement-service считает, wallet-service проводит деньги. Друг друга они не вызывают.

1. feed-simulator публикует результат в `feed.results` с ключом `event_id` и номером версии.
2. settlement-service проверяет inbox и сохраняет результат с версией.
3. Постранично выбирает принятые ставки по исходу из своей проекции, собранной из `bet.events`.
4. На каждый батч одна транзакция: расчёт и события `BetSettled` в outbox. В событии исход, целевая выплата и версия результата.
5. wallet-service читает `BetSettled` и одной транзакцией ставит защёлку `settled_at`, сохраняет исход и версию, считает разницу между целевой выплатой и уже проведённой суммой по этой ставке и проводит только разницу.

Перерасчёт идёт тем же путём: новая версия результата даёт новый `BetSettled` с новой целевой выплатой, кошелёк проводит знаковую дельту. Отдельных команд отмены нет.

После применения расчёта wallet-service публикует в `bet.events` событие `BetSettlementApplied`, после возврата ставки — `BetVoided` (MEC-CONTRACTS). Недостающую часть отрицательной дельты принимает счёт долга `player:debt` (MEC-LEDGER).
