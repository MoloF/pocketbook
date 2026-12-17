---
id: MEC-SERVICES
rev: 10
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
| feed-simulator | Ничем | Конфигурацию сценария | `feed.odds`, `feed.results`, `feed.events` |
| line-service | Линия, в памяти | `feed.odds`, `feed.results`, `feed.events` | `line.odds`; индекс каталога событий в Redis при синхронизации |
| wallet-service | Два модуля в одном процессе. Ставки: ставки с защёлками, ключи идемпотентности, настройки брендов, проекции линии (в памяти) и игрока (в таблице). Ledger: счета и проводки. Общие outbox и inbox | gRPC `PlaceBet`, `GetBet`, `ListBets`, `VoidBet`, `SettleBetManually`, `GetBalance`, `ListEntries`, `GetBrand`, `GetPublicBrand`, `UpdateBrand` и тестовое пополнение `Deposit` от BFF; `settlement.events`, `line.odds`, `player.events` | `bet.events`, `wallet.events` |
| settlement-service | Результаты с версиями и задания их расчёта, расчёты, outbox, inbox. Проекция: принятые ставки по исходам | `feed.results`, `bet.events` | `settlement.events` |
| player-service | Персональные данные, статус и лимиты игрока, ключи шифрования, журнал доступа | gRPC от BFF: регистрация, профиль, заглушка KYC, список и поиск игроков для back-office | `player.events` без персональных данных |
| realtime-service | Ничем; соединения и копия линии в памяти | WebSocket-соединения клиентов по билету BFF и их команды подписки; `line.odds`, `bet.events`, `wallet.events` | Ничего в Kafka; только доставка клиентам |

Каждый сервис работает под своей ролью PostgreSQL с правами только на свои схемы: у wallet-service это `bet` и `wallet`, у settlement-service `settlement`, у player-service `player`. У каждого свои миграции и свои строки подключения, поэтому вынос схем на отдельный инстанс сводится к смене строк подключения.

Роль у сервиса одна. Она владеет схемами сервиса и имеет в них полный доступ: под ней идут и миграции, и работа сервиса, пароль один. Вне своих схем у роли ничего нет. Роли и схемы создаёт стенд, а не миграция; учётная запись администратора стенда нужна только для этого, и имён ролей в миграциях нет. У wallet-service роль `wallet` владеет обеими схемами, `wallet` и `bet`: ставка и холд пишутся одной транзакцией (DEC-100063).

Строк подключения у роли две, обе обязательны и без значения в коде (DEC-100106, DEC-100060). Сервис ходит через PgBouncer, на свой алиас и только в транзакционном режиме (RULE-TRANSACTION-POOLING). Миграции идут напрямую в PostgreSQL, мимо пулера. У wallet-service это `WALLET_POSTGRES_DSN` и `WALLET_POSTGRES_MIGRATE_DSN`. У wallet-service есть и третья строка, тоже обязательная и без значения в коде, — `WALLET_WORKER_POSTGRES_DSN`: фон сервиса, которому нужна база, — relay outbox, сверка ledger, потребитель `player.events`, очистка ключей идемпотентности — ходит своим пулом на свой алиас `wallet_worker` той же роли. Так фон не занимает соединений, которыми сервис отвечает на запросы (DEC-100110). Четвёртая строка, `WALLET_SETTLEMENT_POSTGRES_DSN`, — пул обработчиков `settlement.events` на алиасе `wallet_settlement`: всплеск расчётов не занимает ни соединений запросов, ни соединений фона (DEC-100137). У settlement-service строк две: `SETTLEMENT_POSTGRES_DSN` и `SETTLEMENT_POSTGRES_MIGRATE_DSN`.

У роли свои лимиты соединений, явно заданные на каждом слое (DEC-100105, RULE-CONNECTION-LIMITS-PER-ROLE): пул соединений сервиса, клиентские и серверные соединения в PgBouncer, `CONNECTION LIMIT` роли в PostgreSQL. Лимита на схему в PostgreSQL нет, поэтому схемы сервиса делят лимит его роли: `wallet` и `bet` — лимит роли `wallet`. Общего резерва нет: сервис, выбравший свой лимит, ждёт сам и не отнимает соединений у другого. Другие клиенты той же роли ходят через свои алиасы со своими лимитами: программа нагрузки — через `wallet_load` (DEC-100107), фон wallet-service — через `wallet_worker` (DEC-100110), его расчёты — через `wallet_settlement` (DEC-100137). Числа лимитов — в MEC-CONNECTION-LIMITS.

Redis на стенде один на все сервисы (DEC-100116). Каждый клиент ходит в него своим пользователем ACL — только к своим ключам и нужным ему командам — и своим явным пулом; пользователь `default` отвечает только на `PING`. Пределов памяти и соединений на пользователя у Redis нет: `maxmemory` и `maxclients` общие. Поэтому сумма пулов сверяется с `maxclients` статически, а память клиенты делят, и правило о своих лимитах у каждого потребителя на каждом слое в Redis не выполняется. Риск принят до RM-0007, когда в Redis придут счётчики BFF; станет Redis узким местом — его масштабируют (ADR-100014). Числа — в MEC-INFRA.

## Модули внутри wallet-service

Сервис знает о ставках, а его ledger не знает. Модуль ставок — домен `internal/wallet/betting`, сценарии `internal/wallet/app` и запросы `internal/wallet/store` (ADR-100025), модуль денег — `internal/wallet/ledger`; связаны они в одну сторону:

- сценарий ставок вызывает `ledger.Reserve(ctx, tx, …)` внутри своей транзакции;
- ledger не импортирует ни betting, ни store и видит только игрока, бренд, валюту, сумму, тип операции, `bet_id` и ключ идемпотентности;
- направление зависимости проверяет линтер импортов в CI (PRA-ENG-BOUNDARIES).

Две схемы у одного сервиса оставляют путь назад: если релизы правил приёма начнут мешать деньгам, модуль ставок выносится в отдельный сервис вместе со схемой `bet`.

Каталог в Redis у line-service и есть оговорённое исключение из правила о кэше: сервис при синхронизации собирает готовый индекс, BFF его только читает (ADR-100014).

## Схемы и таблицы

Один инстанс PostgreSQL, у каждого сервиса своя роль с правами только на свои схемы. Миграции ведёт goose: миграции сервиса лежат в одной папке `internal/<service>/migrations/` и применяются одной историей, даже когда схем несколько (MEC-REPOSITORY).

| Схема | Владелец | Таблицы |
| --- | --- | --- |
| `wallet` | wallet-service | `accounts`, `ledger_tx`, `ledger_entries`, `brands`, `brand_currencies`, `outbox_events`, `outbox_relay_lease`, `inbox`, `idempotency_keys` |
| `bet` | wallet-service | `bets`, `bet_selections`, `player_projection`, `player_daily_stakes` |
| `settlement` | settlement-service | `results`, `selections`, `bets`, `settlements`, `outbox_events`, `outbox_relay_lease`, `inbox` |
| `player` | player-service | `players`, `player_keys`, `player_index`, `access_audit`, `player_logins`, `outbox_events`, `outbox_relay_lease` |

- Таблицы `outbox_events` и `outbox_relay_lease`, `inbox` и `idempotency_keys` приходят из пакетов `pkg/outbox`, `pkg/inbox` и `pkg/idem` вместе с индексами; сервис их не описывает (MEC-PACKAGES). Они ложатся в схему, на которую указывает `search_path` роли: у wallet-service это `wallet`, поэтому ключи идемпотентности лежат там, а не рядом со ставками в `bet` (DEC-100111).
- Таблицы схемы `bet` миграция wallet-service называет со схемой, `bet.`: `search_path` роли указывает на `wallet`.
- `bet.player_daily_stakes` — строка-счётчик ставок игрока за сутки UTC в одной валюте; её держит дневной лимит (MEC-BET-PLACEMENT).
- `wallet.brands` и `wallet.brand_currencies` — настройки бренда (DEC-100166): строка бренда с версией — `id` организации бренда в realm, название, домен, уникальный без учёта регистра, регион, локаль, тема, оператор, лицензия, рост коэффициента по умолчанию — и его валюты со знаками от 0 до 18, границами ставки, включением и одной валютой по умолчанию. Неверную строку не пускают `CHECK` и уникальные индексы. Событий и проекций у настроек нет: валюту и границы проверяет сам wallet-service, когда принимает ставку и пополнение (MEC-BET-PLACEMENT); бренд без строки берёт их из конфигурации. Настройки двух брендов стенда кладёт последний шаг `make migrate` (MEC-INFRA).
- У wallet-service один outbox на обе схемы: ставка, холд и события пишутся одной транзакцией.
- Линия в PostgreSQL не хранится: line-service держит её в памяти и восстанавливает из сжатого топика `line.odds`, каталог событий лежит в Redis.
- У bff, line-service, realtime-service и feed-simulator своей схемы нет.
- Все временные колонки `timestamptz`, все суммы `numeric(36,18)`, все ключи UUID, кроме счётчиков ledger.
