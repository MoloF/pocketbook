---
id: MEC-OUTBOX
class: canon
tier: 2
title: "Outbox и inbox"
parent: DOM-EVENTS
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-KAFKA]
---

# Outbox и inbox

Outbox решает проблему двойной записи: атомарно записать и в PostgreSQL, и в Kafka нельзя. Поэтому событие пишется в таблицу той же транзакцией, что и бизнес-изменение, а в Kafka его переносит отдельный процесс, relay.

Без outbox возможны два сбоя. Commit прошёл, а публикация упала: ставка есть, settlement о ней не узнает. Публикация прошла, а транзакция откатилась: рассчитывается несуществующая ставка.

```sql
CREATE TABLE outbox_events (
  id            uuid PRIMARY KEY,                 -- UUID v7, time-ordered
  event_type    text NOT NULL,
  topic         text NOT NULL,
  partition_key text NOT NULL,
  headers       jsonb NOT NULL DEFAULT '{}',      -- carries traceparent
  payload       bytea NOT NULL,
  status        text NOT NULL DEFAULT 'pending',  -- pending, sent, failed
  attempts      int  NOT NULL DEFAULT 0,
  available_at  timestamptz,                      -- retry backoff: not before
  locked_until  timestamptz,                      -- lease held while publishing
  published_at  timestamptz,
  created_at    timestamptz NOT NULL DEFAULT now()
);

-- claim path
CREATE INDEX outbox_pending_claim ON outbox_events (created_at, id)
  WHERE status = 'pending';
-- retention cleanup
CREATE INDEX outbox_cleanup ON outbox_events (published_at)
  WHERE published_at IS NOT NULL;
```

## Цикл relay

1. Захват пачки короткой транзакцией: строки `pending`, у которых наступило `available_at` и истекла аренда, выбираются с `FOR UPDATE SKIP LOCKED`, им ставится `locked_until` и увеличивается `attempts`.
2. Публикация в Kafka вне транзакции, с `acks=all` и дедлайном на каждую отправку.
3. Успех: `status = 'sent'` и `published_at`. Ошибка: `available_at` с растущей задержкой; после предела попыток `failed` и алерт.
4. Если relay упал между шагами 2 и 3, аренда истекает и пачка отправляется снова. Дубль снимает потребитель.

## Что нужно продумать

- **Порядок.** Несколько relay на одной таблице публикуют пачки параллельно и порядок событий одного ключа не гарантируют. Для денежных событий активен один relay на шард ключей, лидер выбирается через `pg_advisory_lock`. События проекций порядка не требуют: их защищает версия.
- **Дедлайн на отправку.** Без него relay может зависнуть на публикации без ошибки, и события перестают уходить молча. В Go у каждой отправки контекст с дедлайном, а зависание видно по возрасту самого старого неопубликованного события.
- **Индексы входят в пакет.** Два частичных индекса создаёт миграция самого пакета, и при старте пакет проверяет, что они есть. Без них захват и очистка сканируют всю таблицу.
- **Ловушка с курсором.** Нельзя читать «всё, что новее последнего увиденного»: транзакции коммитятся не в порядке создания строк, и часть будет пропущена. Условие выборки только по статусу.
- **Очистка.** Опубликованные строки старше срока хранения удаляются пачками. Иначе таблица растёт и выборка замедляется.
- **Трейс.** В `headers` сохраняется `traceparent`, relay переносит его в заголовки Kafka. Трейс не рвётся на границе outbox.
- **Альтернатива.** CDC через Debezium читает WAL и заменяет relay. Выбран свой relay: он целиком виден в коде и не добавляет стенду ещё один компонент. Debezium описывается в ADR как рассмотренный вариант.

## Inbox на стороне потребителя

```sql
CREATE TABLE inbox (
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
```

Обработчик работает одной транзакцией: `INSERT INTO inbox ... ON CONFLICT DO NOTHING`, затем бизнес-логика и свои записи в outbox. Если вставлено 0 строк, сообщение уже обработано и пропускается. Offset в Kafka коммитится только после коммита в базе.

Обе части живут в общих пакетах `pkg/outbox` и `pkg/inbox`, одна реализация на все сервисы.
