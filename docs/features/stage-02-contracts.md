---
id: RM-0002
class: spec
status: draft
title: "Этап 2. Контракты"
parent: MEC-CONTRACTS
scope: [events]
release: bet-path
priority: must
estimate: 3-4
date: "2026-12-09"
links:
  depends_on: [RM-0001]
---

# Этап 2. Контракты

## Зачем

Владелец события и его потребитель собираются с одними сгенерированными типами, а несовместимое изменение контракта не проходит CI (RULE-TYPED-CONTRACTS).

## Что входит

- Конверт события и события линии, игрока, ставки, кошелька и расчёта из MEC-CONTRACTS.
- gRPC wallet-service и player-service.
- Генерация типов в `gen/`; `buf lint` и `buf breaking` в CI.

## Не входит

Обработчики событий и реализации gRPC: они появляются на этапах своих сервисов.

## Опирается на

MEC-CONTRACTS, MEC-PROJECTIONS, MEC-KAFKA.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): Типизированные контракты: Protobuf и buf, поля только добавляются.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Контракты описаны и генерируются {#AC-01 done=false}

Все события и методы gRPC из MEC-CONTRACTS описаны в `proto/`, типы генерируются в `gen/` командой `make proto`.

### `buf breaking` падает на несовместимом изменении {#AC-02 done=false}

Проверка применяет к контракту несовместимую правку и получает ненулевой код `buf breaking`.

## Реализация

Заполняется после реализации: ссылка на pull request и тесты критериев.
