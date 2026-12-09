---
id: MEC-LEDGER
class: canon
tier: 2
title: "Ledger"
parent: DOM-MONEY
owner: molof
reviewed: 2026-12-09
---

# Ledger

Баланс игрока хранится как сумма проводок. Каждая операция пишет минимум две проводки с нулевой суммой: деньги не возникают и не исчезают, а переходят между счетами.

| Операция | Откуда → куда |
| --- | --- |
| Пополнение | `house:deposits` → `player:cash` |
| Холд при приёме ставки | `player:cash` → `player:hold` |
| Снятие холда при возврате ставки | `player:hold` → `player:cash` |
| Проигрыш | `player:hold` → `house:bets` |
| Выигрыш | `player:hold` → `house:bets` на сумму ставки, затем `house:bets` → `player:cash` на сумму выплаты |
| Перерасчёт | Знаковая дельта между новой целевой выплатой и уже проведённой: `house:bets` → `player:cash` или обратно |

```sql
CREATE TABLE wallet.accounts (
  id             bigserial PRIMARY KEY,
  brand_id       uuid NOT NULL,
  owner_id       uuid NOT NULL,        -- player_id; a fixed system UUID for house accounts
  kind           text NOT NULL,        -- cash, hold, debt, house_bets, house_deposits
  currency       varchar(8) NOT NULL,
  balance        numeric(36,18) NOT NULL DEFAULT 0,
  allow_negative boolean NOT NULL DEFAULT false,
  CHECK (allow_negative OR balance >= 0),
  UNIQUE (brand_id, owner_id, kind, currency)
);

CREATE TABLE wallet.ledger_tx (
  id              uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  kind            text NOT NULL,
  bet_id          uuid,                -- set for bet-related operations
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE wallet.ledger_entries (
  id         bigserial PRIMARY KEY,
  tx_id      uuid NOT NULL REFERENCES wallet.ledger_tx(id),
  account_id bigint NOT NULL REFERENCES wallet.accounts(id),
  amount     numeric(36,18) NOT NULL   -- positive = credit, negative = debit
);
```

## Правила

- Суммы хранятся как `numeric(36,18)`. Для криптовалют нужны 18 знаков, а `bigint` в минимальных единицах переполняется уже на 9,2 ETH. В Go деньги идут через десятичный тип в `pkg/money`, `float` запрещён.
- Проводки только добавляются. Исправление оформляется новой операцией на дельту, старые строки не изменяются.
- `balance` в `accounts` служит кэшем и обновляется той же транзакцией, что и проводки. `CHECK` не даёт счёту игрока уйти в минус даже при ошибке в коде.
- Списание делается одной командой: `UPDATE wallet.accounts SET balance = balance - $1 WHERE id = $2 AND balance >= $1`. Ноль затронутых строк означает «недостаточно средств». Конкурентные списания одного игрока выстраиваются в очередь на блокировке строки.
- Счета блокируются в порядке возрастания `id`. Без этого две операции над одной парой счетов дают deadlock.
- Повтор операции с тем же `idempotency_key` находит существующую `ledger_tx` и возвращает её результат.
- Счёт `house:bets` затрагивает каждая ставка, и его строка становится узким местом. Решение: не вести кэш баланса для счетов дома или разбить счёт на N подсчетов по `hash(player_id)`.
- Отрицательная дельта при перерасчёте может превысить баланс, если игрок уже потратил выигрыш. Нужна явная политика: недостающая часть уходит на счёт долга `player:debt`, а не ломает обработку события.

## Как доказать корректность

- Property-тест: случайная последовательность операций, после каждой сумма всех проводок равна нулю, а `balance` каждого счёта равен сумме его проводок.
- Тест на конкуренцию: 1000 параллельных холдов на счёт, где денег хватает на 100. Успешных ровно 100.
- Фоновая сверка раз в минуту считает те же инварианты и публикует метрику `ledger_invariant_violations`. Значение больше нуля вызывает критический алерт.
