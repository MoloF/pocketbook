---
id: RM-0005
class: spec
status: draft
title: "Этап 5. Приём ставки"
parent: MEC-BET-PLACEMENT
scope: [betting]
release: bet-path
priority: must
estimate: 10-14
date: "2026-12-09"
links:
  depends_on: [RM-0004]
---

# Этап 5. Приём ставки

## Зачем

Главный путь проекта: ставка, холд и события появляются одной транзакцией в одном сервисе (RULE-HOT-PATH-ONE-TX).

## Что входит

- `pkg/latch` и `pkg/idem`.
- Модуль `internal/wallet/betting`: правила приёма, защёлки, ключи идемпотентности.
- Проекции линии в памяти и игрока в таблице `bet.player_projection`.
- Миграции схемы `bet`; gRPC `PlaceBet`, `GetBet`, `ListBets`, `GetBalance`, `Deposit`.

## Не входит

Расчёт и возврат ставки (RM-0009); REST и права (RM-0007).

## Опирается на

MEC-BET-PLACEMENT, MEC-BET-STATUS, MEC-IDEMPOTENCY, MEC-PROJECTIONS, MEC-LEDGER.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): Горячий путь: варианты A–D и выбор A. Статус ставки: защёлки и колонка `status` как проекция.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Один ключ — одна ставка {#AC-01 done=false}

50 параллельных `PlaceBet` с одним ключом дают одну ставку и один холд.

### Каждый код отказа покрыт тестом {#AC-02 done=false}

Для каждого кода отказа из MEC-BET-PLACEMENT есть тест, который его получает.

### Ставка, холд и события атомарны {#AC-03 done=false}

Ставка, холд и события появляются вместе или не появляются вовсе.

## Реализация

Заполняется после реализации: ссылка на pull request и тесты критериев.
