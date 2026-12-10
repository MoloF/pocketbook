---
id: MEC-SERVICES
rev: 4
class: canon
tier: 2
title: "Сервисы и границы данных"
parent: DOM-ARCH
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-ARCH-RULES]
---

# Сервисы и границы данных

Семь сервисов: BFF на входе, пять доменных в ядре и realtime-service во внешнем контуре. У каждого доменного сервиса свои схемы в PostgreSQL, между собой они общаются только событиями.

| Сервис | Владеет | Принимает | Публикует |
| --- | --- | --- | --- |
| bff | Ничем; в Redis читает индекс каталога и ведёт счётчики лимита запросов | REST от клиентов | gRPC-вызовы в доменные сервисы; билеты для realtime-service |
| feed-simulator | Ничем | Конфигурацию сценария | `feed.odds`, `feed.results` |
| line-service | Линия | `feed.odds` | `line.odds`; индекс каталога событий в Redis при синхронизации |
| wallet-service | Два модуля в одном процессе. Ставки: ставки с защёлками, ключи идемпотентности, проекции линии (в памяти) и игрока (в таблице). Ledger: счета и проводки. Общие outbox и inbox | gRPC `PlaceBet`, `GetBalance` и тестовое пополнение от BFF; `settlement.events`, `line.odds`, `player.events` | `bet.events`, `wallet.events` |
| settlement-service | Расчёты, outbox, inbox. Проекция: принятые ставки по исходам | `feed.results`, `bet.events` | `settlement.events` |
| player-service | Персональные данные, статус и лимиты игрока, ключи шифрования, журнал доступа | gRPC от BFF: регистрация, профиль, заглушка KYC | `player.events` без персональных данных |
| realtime-service | Ничем; соединения и копия линии в памяти | WebSocket-соединения клиентов по билету BFF и их команды подписки; `line.odds`, `bet.events`, `wallet.events` | Ничего в Kafka; только доставка клиентам |

Каждый сервис работает под своей ролью PostgreSQL с правами только на свои схемы: у wallet-service это `bet` и `wallet`, у settlement-service `settlement`, у player-service `player`. У каждого свои миграции и свои строки подключения, поэтому вынос схем на отдельный инстанс сводится к смене строк подключения.

Роль у сервиса одна. Она владеет схемами сервиса и имеет в них полный доступ: под ней идут и миграции, и работа сервиса, пароль один. Вне своих схем у роли ничего нет. Роли и схемы создаёт стенд, а не миграция; учётная запись администратора стенда нужна только для этого, и имён ролей в миграциях нет. У wallet-service роль `wallet` владеет обеими схемами, `wallet` и `bet`: ставка и холд пишутся одной транзакцией (DEC-100063).

Строк подключения у роли две, обе обязательны и без значения в коде (DEC-100106, DEC-100060). Сервис ходит через PgBouncer, на свой алиас и только в транзакционном режиме (RULE-TRANSACTION-POOLING). Миграции идут напрямую в PostgreSQL, мимо пулера. У wallet-service это `WALLET_POSTGRES_DSN` и `WALLET_POSTGRES_MIGRATE_DSN`.

У роли свои лимиты соединений, явно заданные на каждом слое (DEC-100105, RULE-CONNECTION-LIMITS-PER-ROLE): пул соединений сервиса, клиентские и серверные соединения в PgBouncer, `CONNECTION LIMIT` роли в PostgreSQL. Лимита на схему в PostgreSQL нет, поэтому схемы сервиса делят лимит его роли: `wallet` и `bet` — лимит роли `wallet`. Общего резерва нет: сервис, выбравший свой лимит, ждёт сам и не отнимает соединений у другого. Другой клиент той же роли, программа нагрузки, ходит через свой алиас со своими лимитами (DEC-100107). Числа лимитов — в MEC-INFRA.

## Модули внутри wallet-service

Сервис знает о ставках, а его ledger не знает. Модули лежат в разных пакетах, `internal/wallet/betting` и `internal/wallet/ledger`, и связаны в одну сторону:

- betting вызывает `ledger.Reserve(ctx, tx, …)` внутри своей транзакции;
- ledger не импортирует betting и видит только игрока, бренд, валюту, сумму, тип операции, `bet_id` и ключ идемпотентности;
- направление зависимости проверяет линтер импортов в CI.

Две схемы у одного сервиса оставляют путь назад: если релизы правил приёма начнут мешать деньгам, модуль ставок выносится в отдельный сервис вместе со схемой `bet`.

Каталог в Redis у line-service и есть оговорённое исключение из правила о кэше: сервис при синхронизации собирает готовый индекс, BFF его только читает.

## Схемы и таблицы

Один инстанс PostgreSQL, у каждого сервиса своя роль с правами только на свои схемы. Миграции ведёт goose: миграции сервиса лежат в одной папке `internal/<service>/migrations/` и применяются одной историей, даже когда схем несколько (MEC-REPOSITORY).

| Схема | Владелец | Таблицы |
| --- | --- | --- |
| `wallet` | wallet-service | `accounts`, `ledger_tx`, `ledger_entries`, `outbox_events`, `inbox` |
| `bet` | wallet-service | `bets`, `bet_selections`, `idempotency_keys`, `player_projection` |
| `settlement` | settlement-service | `results`, `open_bets`, `settlements`, `outbox_events`, `inbox` |
| `player` | player-service | `players`, `player_keys`, `player_index`, `access_audit`, `outbox_events` |

- Таблицы `outbox_events` и `inbox` приходят из пакетов `pkg/outbox` и `pkg/inbox` вместе с индексами; сервис их не описывает (MEC-PACKAGES).
- У wallet-service один outbox на обе схемы: ставка, холд и события пишутся одной транзакцией.
- Линия в PostgreSQL не хранится: line-service держит её в памяти и восстанавливает из сжатого топика `line.odds`, каталог событий лежит в Redis.
- У bff, realtime-service и feed-simulator своей схемы нет.
- Все временные колонки `timestamptz`, все суммы `numeric(36,18)`, все ключи UUID, кроме счётчиков ledger.
