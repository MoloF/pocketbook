---
class: generated
generator: spec export index
source: front-matter of the repository's documents
---

# Documentation index

<!-- Built by `spec export index`. Manual edits are overwritten on rebuild, and `spec check` rejects them. -->

Reading protocol (§9): this index, then at most three documents. Needing a third step means the index is wrong: fix it rather than reading further.

## Canon

- [CLAUDE.md](../CLAUDE.md) Pocketbook — ядро приёма и расчёта ставок ·  · tier 0
- [docs/spec/architecture/README.md](spec/architecture/README.md) Архитектура ·  · tier 1
- [docs/spec/architecture/contours.md](spec/architecture/contours.md) Ядро и внешний контур ·  · tier 2
- [docs/spec/architecture/projections.md](spec/architecture/projections.md) Проекции ·  · tier 2
- [docs/spec/architecture/rules.md](spec/architecture/rules.md) Архитектурные правила ·  · tier 2
- [docs/spec/architecture/scaling.md](spec/architecture/scaling.md) Параллелизм и горизонтальное масштабирование ·  · tier 2
- [docs/spec/architecture/services.md](spec/architecture/services.md) Сервисы и границы данных ·  · tier 2
- [docs/spec/betting/README.md](spec/betting/README.md) Ставка ·  · tier 1
- [docs/spec/betting/line.md](spec/betting/line.md) Фид и линия ·  · tier 2
- [docs/spec/betting/placement.md](spec/betting/placement.md) Приём ставки ·  · tier 2
- [docs/spec/betting/settlement.md](spec/betting/settlement.md) Расчёт и перерасчёт ·  · tier 2
- [docs/spec/betting/status.md](spec/betting/status.md) Статус как проекция защёлок ·  · tier 2
- [docs/spec/edge/README.md](spec/edge/README.md) Вход и доставка ·  · tier 1
- [docs/spec/edge/bff.md](spec/edge/bff.md) BFF и доступ ·  · tier 2
- [docs/spec/edge/realtime.md](spec/edge/realtime.md) realtime-service ·  · tier 2
- [docs/spec/events/README.md](spec/events/README.md) События ·  · tier 1
- [docs/spec/events/contracts.md](spec/events/contracts.md) Контракты ·  · tier 2
- [docs/spec/events/kafka.md](spec/events/kafka.md) Kafka ·  · tier 2
- [docs/spec/events/outbox.md](spec/events/outbox.md) Outbox и inbox ·  · tier 2
- [docs/spec/money/README.md](spec/money/README.md) Деньги ·  · tier 1
- [docs/spec/money/idempotency.md](spec/money/idempotency.md) Идемпотентность ·  · tier 2
- [docs/spec/money/ledger.md](spec/money/ledger.md) Ledger ·  · tier 2
- [docs/spec/platform/README.md](spec/platform/README.md) Платформа ·  · tier 1
- [docs/spec/platform/infrastructure.md](spec/platform/infrastructure.md) Стенды: docker-compose и Terraform ·  · tier 2
- [docs/spec/platform/observability.md](spec/platform/observability.md) Observability ·  · tier 2
- [docs/spec/platform/packages.md](spec/platform/packages.md) Общие пакеты ·  · tier 2
- [docs/spec/platform/repository.md](spec/platform/repository.md) Репозиторий ·  · tier 2
- [docs/spec/player/README.md](spec/player/README.md) Игрок ·  · tier 1
- [docs/spec/player/pii.md](spec/player/pii.md) PII ·  · tier 2
- [docs/spec/pocketbook.md](spec/pocketbook.md) Pocketbook ·  · tier 2
- [docs/spec/practices/engineering/stability.md](spec/practices/engineering/stability.md) Разработка: стабильность и выдержка · practices · tier 2
- [docs/spec/practices/engineering/workflow.md](spec/practices/engineering/workflow.md) Разработка: правила работы · practices · tier 2

## Decisions

- [ADR-001](adr/ADR-001-stability-soak-policy.md) Stability policy: soak runs, a robust memory slope and loop watchdogs · platform · accepted
- [ADR-100001](adr/ADR-100001-shared-code-one-go-module.md) Shared code: one Go module per repository, mechanisms in pkg/, import boundaries held by the linter · platform · accepted
- [ADR-100002](adr/ADR-100002-language-english-in-code.md) Language: English in code, commit messages, ADRs, runbooks and README; Russian in the spec · docs · accepted
- [ADR-100003](adr/ADR-100003-observability-first-collector-sampling.md) Observability from day one: logs, metrics and traces in the first service, trace sampling in the Collector · platform · accepted
- [ADR-100005](adr/ADR-100005-typed-contracts-protobuf-buf.md) Typed contracts: Protobuf and buf, fields are only added · events · accepted
- [ADR-100006](adr/ADR-100006-money-numeric-double-entry.md) Money: numeric(36,18), double entry, entries are only added · money · accepted
- [ADR-100007](adr/ADR-100007-data-one-postgresql-schema-role-per-service.md) Data: one PostgreSQL, a schema and a role per service · platform · accepted
- [ADR-100008](adr/ADR-100008-event-delivery-outbox-inbox-own-relay.md) Event delivery: transactional outbox and inbox, an own relay instead of CDC · events · accepted
- [ADR-100009](adr/ADR-100009-service-communication-kafka-events-only.md) Service communication: Kafka events only · events · accepted
- [ADR-100010](adr/ADR-100010-data-pgbouncer-transaction-mode-limits-per-role.md) Data: PgBouncer in transaction mode, connection limits per role on every layer · platform · accepted
- [ADR-100011](adr/ADR-100011-pgbouncer-auth-alias-bound-to-its-user.md) PgBouncer authentication: every alias bound to its own user by pg_hba.conf · platform · accepted
- [ADR-100012](adr/ADR-100012-hot-path-one-service-one-transaction.md) Hot path: one service accepts a bet in one transaction (option A) · betting · accepted
- [ADR-100013](adr/ADR-100013-bet-status-latches-status-column-projection.md) Bet status: latches, and a status column kept only as their projection · betting · accepted
- [ADR-100014](adr/ADR-100014-line-in-memory-catalog-shared-redis.md) Line: in memory, restored from the compacted line.odds; the catalog in one shared Redis · betting · accepted
- [ADR-100015](adr/ADR-100015-line-forget-silent-match-age-guard.md) Line: a silent match is forgotten, and late odds are kept out by their age · betting · accepted
- [DEC-0001](records/DEC/DEC-0001.md) Pocketbook ведётся через SpecEngine и его хаб · docs · accepted
- [DEC-100001](records/DEC/DEC-100001.md) Первый слой Terraform уже сейчас · docs · accepted
- [DEC-100002](records/DEC/DEC-100002.md) Пустой сервис — `cmd/wallet` (wallet-service): запуск и сборка HTTP-сервера в `internal/wa… · docs · accepted
- [DEC-100003](records/DEC/DEC-100003.md) На этапе 1 в корне лежит `buf.yaml` (модуль `proto`, правила lint STANDARD и breaking FILE);… · docs · accepted
- [DEC-100004](records/DEC/DEC-100004.md) Go 1.27.5 — последняя стабильная версия на go.dev на 2026-12-09 (выпущена 2026-12-04):… · docs · accepted
- [DEC-100005](records/DEC/DEC-100005.md) `make load` без параметров — профиль smoke: 30 с, 20 запросов/с, бюджет только н… · docs · accepted
- [DEC-100006](records/DEC/DEC-100006.md) Стенд и выдержка на каждом PR · docs · accepted
- [DEC-100007](records/DEC/DEC-100007.md) На первом этапе только вывод в консоль · docs · accepted
- [DEC-100008](records/DEC/DEC-100008.md) Предложениями через хаб · docs · accepted
- [DEC-100009](records/DEC/DEC-100009.md) 1. Инструмент — goose. Миграция — один файл .sql с обычным SQL и строкой-ком… · docs · accepted
- [DEC-100010](records/DEC/DEC-100010.md) Выборка остаётся канонической: все трейсы с ошибкой, все медленнее 50… · docs · accepted
- [DEC-100011](records/DEC/DEC-100011.md) Пометить закрытым, документ не сокращать · docs · accepted
- [DEC-100012](records/DEC/DEC-100012.md) `internal/<service>/migrations/*.sql`. Каталог сервиса в этом репозитории — `internal/<servic… · docs · accepted
- [DEC-100013](records/DEC/DEC-100013.md) Назвать исключения в правиле · docs · accepted
- [DEC-100014](records/DEC/DEC-100014.md) Уточнить фразу канона · docs · accepted
- [DEC-100015](records/DEC/DEC-100015.md) Оставить номера хаба · docs · accepted
- [DEC-100016](records/DEC/DEC-100016.md) Готовый выпуск в папку проекта, линтер сразу · docs · accepted
- [DEC-100017](records/DEC/DEC-100017.md) Слой `infra/envs/local/01-platform` вызывает модуль `infra/modules/cluster`; других слоёв и м… · docs · accepted
- [DEC-100018](records/DEC/DEC-100018.md) Middleware `pkg/obs` оборачивает маршрут, а не весь сервер. Спан, счётчик, гист… · docs · accepted
- [DEC-100019](records/DEC/DEC-100019.md) OTLP по HTTP (protobuf) на приёмник Collector `http://localhost:4318/v1/traces`; адрес задаёт пере… · docs · accepted
- [DEC-100020](records/DEC/DEC-100020.md) Собственный middleware на API OpenTelemetry (около сорока строк), библиотека otelhttp… · docs · accepted
- [DEC-100021](records/DEC/DEC-100021.md) Три переменные: `WALLET_HTTP_ADDR` (по умолчанию `127.0.0.1:8081`, там /healthz и /metrics), `OTE… · docs · accepted
- [DEC-100022](records/DEC/DEC-100022.md) `make migrate` обходит `migrations/<schema>/` и для каждого каталога вызывает `goose -dir m… · docs · accepted
- [DEC-100023](records/DEC/DEC-100023.md) Стенд одноразовый: именованных томов нет, `make down` выполняет `docker compose d… · docs · accepted
- [DEC-100024](records/DEC/DEC-100024.md) Prometheus собирает метрики с `host.docker.internal:8081` раз в 5 с; в compose имя сопостав… · docs · accepted
- [DEC-100025](records/DEC/DEC-100025.md) Частота, длительность и бюджеты обоих профилей записаны в `load/healthz.budg… · docs · accepted
- [DEC-100026](records/DEC/DEC-100026.md) Образы: postgres:19.0, apache/kafka:4.4.0, redis:8.12.2, quay.io/keycloak/keycloak:26.8.2, otel/opentelemetry-collector… · docs · accepted
- [DEC-100027](records/DEC/DEC-100027.md) После `terraform apply` и проверки `bin/kind get clusters` цель `infra-up` спрашивает сам уз… · docs · accepted
- [DEC-100028](records/DEC/DEC-100028.md) `make infra-down` вызывает `terraform destroy -refresh=false`: состояние не перечитывается,… · docs · accepted
- [DEC-100029](records/DEC/DEC-100029.md) `runs-on: ubuntu-26.04` в обоих заданиях. На этом образе Docker 29.4 и Compose 5.1, те же ве… · docs · accepted
- [DEC-100030](records/DEC/DEC-100030.md) В задании `checks` на событии pull request шаг `git fetch --no-tags --depth=1 origin main:main` созд… · docs · accepted
- [DEC-100031](records/DEC/DEC-100031.md) Оставить шесть, как в коде · docs · accepted
- [DEC-100032](records/DEC/DEC-100032.md) Исправить сейчас · docs · accepted
- [DEC-100033](records/DEC/DEC-100033.md) Всегда в корне строки, исправить сейчас · docs · accepted
- [DEC-100034](records/DEC/DEC-100034.md) Строку о панике пишет middleware · docs · accepted
- [DEC-100035](records/DEC/DEC-100035.md) 1. Middleware перехватывает панику, записывает телеметрию и передаёт пани… · docs · accepted
- [DEC-100036](records/DEC/DEC-100036.md) Вторая история на пакет · docs · accepted
- [DEC-100037](records/DEC/DEC-100037.md) Конфиг сервиса — структура Go с тегами `env` и `envDefault`; её читает библиот… · docs · accepted
- [DEC-100038](records/DEC/DEC-100038.md) Принять как есть · docs · accepted
- [DEC-100039](records/DEC/DEC-100039.md) 1. Push в main, который меняет только docs/ и CLAUDE.md, прогон не запускает. Влад… · docs · accepted
- [DEC-100040](records/DEC/DEC-100040.md) Тип в заголовке сообщения · docs · accepted
- [DEC-100041](records/DEC/DEC-100041.md) Не хранить, генерировать перед сборкой · docs · accepted
- [DEC-100042](records/DEC/DEC-100042.md) Оставить до первого отправителя · docs · accepted
- [DEC-100043](records/DEC/DEC-100043.md) 1. События: все девять из MEC-CONTRACTS, включая `OddsReceived` и `ResultReported` (верен AC-01). · docs · accepted
- [DEC-100044](records/DEC/DEC-100044.md) 1. Суммы, коэффициенты, лимиты — `string` с десятичной записью; `float` и `double… · docs · accepted
- [DEC-100045](records/DEC/DEC-100045.md) AC-01. Тест Go `proto/contracts_test.go` обходит сгенерированные дескрипторы и свер… · docs · accepted
- [DEC-100046](records/DEC/DEC-100046.md) Оставить двенадцать файлов · docs · accepted
- [DEC-100047](records/DEC/DEC-100047.md) Поле пустое · docs · accepted
- [DEC-100048](records/DEC/DEC-100048.md) Метод остаётся, маршрут позже · docs · accepted
- [DEC-100049](records/DEC/DEC-100049.md) Оставить как в коде · docs · accepted
- [DEC-100050](records/DEC/DEC-100050.md) Оставить как в каноне · docs · accepted
- [DEC-100051](records/DEC/DEC-100051.md) Одна запись генерации на все команды · docs · accepted
- [DEC-100052](records/DEC/DEC-100052.md) Тесты дополнены, продуктовые файлы не тронуты. AC-01: 1) конверт — ровно… · docs · accepted
- [DEC-100053](records/DEC/DEC-100053.md) 1. Версии начинаются с 1. Ноль в `entity_version` конверта значит «версия не з… · docs · accepted
- [DEC-100054](records/DEC/DEC-100054.md) Ветка раннего выхода и её сообщение убраны из рецепта `proto`. Без контр… · docs · accepted
- [DEC-100055](records/DEC/DEC-100055.md) Все шесть операций сейчас · docs · accepted
- [DEC-100056](records/DEC/DEC-100056.md) Как в спецификации, плюс два индекса · docs · accepted
- [DEC-100057](records/DEC/DEC-100057.md) Модуль денег сам добавляет к ключу вид операции · docs · accepted
- [DEC-100058](records/DEC/DEC-100058.md) Оставить `ref=refs/heads/main`. Рецепт `proto` называет ветку полным именем в `git re… · docs · accepted
- [DEC-100059](records/DEC/DEC-100059.md) Своя небольшая обёртка · docs · accepted
- [DEC-100060](records/DEC/DEC-100060.md) Пароля в коде нет: строка подключения обязательна · docs · accepted
- [DEC-100061](records/DEC/DEC-100061.md) Не сейчас: у прохода сверки есть срок · docs · accepted
- [DEC-100062](records/DEC/DEC-100062.md) Вторая метрика: время последней успешной сверки · docs · accepted
- [DEC-100063](records/DEC/DEC-100063.md) У сервиса одна роль PostgreSQL. Она владеет схемой сервиса и имеет в ней п… · docs · accepted
- [DEC-100064](records/DEC/DEC-100064.md) Счёт создаётся при первой операции; у дома одна ненулевая константа · docs · accepted
- [DEC-100065](records/DEC/DEC-100065.md) У счетов дома (house_deposits, house_bets) кэш баланса не ведётся: проводки пишут… · docs · accepted
- [DEC-100066](records/DEC/DEC-100066.md) Перерасчёт вниз не отказывает никогда. Под блокировкой строки cash иг… · docs · accepted
- [DEC-100067](records/DEC/DEC-100067.md) В первую миграцию добавлены два индекса. · docs · accepted
- [DEC-100068](records/DEC/DEC-100068.md) 1) Найти или создать счета. 2) Заблокировать строки счетов игрока, кот… · docs · accepted
- [DEC-100069](records/DEC/DEC-100069.md) Проигрыш, выигрыш и перерасчёт делят один ключ: 'settle:<bet_id>:<версия рез… · docs · accepted
- [DEC-100070](records/DEC/DEC-100070.md) Не хранить, генерировать тем же шагом, что и контракты · docs · accepted
- [DEC-100071](records/DEC/DEC-100071.md) Рядом с настройкой sqlc сервиса лежит файл SQL в одну строку — CREATE SCHEMA wal… · docs · accepted
- [DEC-100072](records/DEC/DEC-100072.md) 1) Знаки считаются как записаны, с ведущими и хвостовыми нулями: «0999999… · docs · accepted
- [DEC-100073](records/DEC/DEC-100073.md) Тот же прогон, плюс операции с деньгами напрямую по базе · docs · accepted
- [DEC-100074](records/DEC/DEC-100074.md) Сверено 2026-12-10 по proxy.golang.org (@latest) и страницам релизов. В go.mod: github.com/jackc/p… · docs · accepted
- [DEC-100075](records/DEC/DEC-100075.md) 1) Один контейнер PostgreSQL на тестовый пакет, поднимается в TestMain; тег обр… · docs · accepted
- [DEC-100076](records/DEC/DEC-100076.md) 1) make up после готовности стенда вызывает make migrate. 2) Рецепт migrate получае… · docs · accepted
- [DEC-100077](records/DEC/DEC-100077.md) 1. У игрока по балансу на валюту. Баланс — это счета игрока в ledger в это… · docs · accepted
- [DEC-100078](records/DEC/DEC-100078.md) Release, Lose и Win до блокировок читают, что положил на счёт hold холд этой ст… · docs · accepted
- [DEC-100079](records/DEC/DEC-100079.md) Схема не меняется (DEC-100056). Закрыто кодом: все счета операции строятся… · docs · accepted
- [DEC-100080](records/DEC/DEC-100080.md) Старт: только соединение — один запрос к базе со сроком 10 с; база не о… · docs · accepted
- [DEC-100081](records/DEC/DEC-100081.md) Нагрузка ledger: частота в файле профилей (ledger_rate), операции идут по часа… · docs · accepted
- [DEC-100082](records/DEC/DEC-100082.md) Поднять до 20 мс сейчас · docs · accepted
- [DEC-100083](records/DEC/DEC-100083.md) Срок — отдельная переменная WALLET_RECONCILE_TIMEOUT, по умолчанию 30s, рядом с п… · docs · accepted
- [DEC-100084](records/DEC/DEC-100084.md) Обвязка вынесена сейчас в пакет internal/wallet/pgtest: его импортируют только… · docs · accepted
- [DEC-100085](records/DEC/DEC-100085.md) Проверять и бренд · docs · accepted
- [DEC-100086](records/DEC/DEC-100086.md) Оставить четвёртый бюджет, дополнить решение · docs · accepted
- [DEC-100087](records/DEC/DEC-100087.md) Предел в модуле денег: 512 байт · docs · accepted
- [DEC-100088](records/DEC/DEC-100088.md) После конца операций ledger программа ждёт один период сверки и ещё пят… · docs · accepted
- [DEC-100089](records/DEC/DEC-100089.md) Отсекает модуль ставок (этап расчёта) · docs · accepted
- [DEC-100090](records/DEC/DEC-100090.md) 1. Дельта топика сериализуется один раз; всем подписчикам в очередь и… · docs · accepted
- [DEC-100091](records/DEC/DEC-100091.md) SQL без схемы, схему задаёт роль сервиса · docs · accepted
- [DEC-100092](records/DEC/DEC-100092.md) Аренда одной строкой, без блокировок сессии · docs · accepted
- [DEC-100093](records/DEC/DEC-100093.md) CREATE TABLE outbox_events ( · docs · accepted
- [DEC-100094](records/DEC/DEC-100094.md) Конвейер внутри программы нагрузки · docs · accepted
- [DEC-100095](records/DEC/DEC-100095.md) Повтор на месте и отдельный топик для негодных · docs · accepted
- [DEC-100096](records/DEC/DEC-100096.md) Сторож включён всегда · docs · accepted
- [DEC-100097](records/DEC/DEC-100097.md) Значения лежат в структурах конфигурации пакетов; переменные окруж… · docs · accepted
- [DEC-100098](records/DEC/DEC-100098.md) 1) Kafka: franz-go, точная версия в go.mod на день реализации. Producer (acks=all, идемпо… · docs · accepted
- [DEC-100099](records/DEC/DEC-100099.md) 1. На стенде появляется Grafana Pyroscope: контейнер в compose (в kind — на этапе 11)… · docs · accepted
- [DEC-100100](records/DEC/DEC-100100.md) Отдельной задачей сразу после этапа 4 · docs · accepted
- [DEC-100101](records/DEC/DEC-100101.md) PostgreSQL стенда docker-compose работает с настройкой fsync=off: журнал пишется в п… · docs · accepted
- [DEC-100102](records/DEC/DEC-100102.md) 1) Тесты: модуль kafka из testcontainers образ стенда apache/kafka не запускает (он по… · docs · accepted
- [DEC-100103](records/DEC/DEC-100103.md) 1) outbox.Add принимает сообщение с методом GetEnvelope (конверт из gen/): тип и event… · docs · accepted
- [DEC-100104](records/DEC/DEC-100104.md) Заменяет PR-100155. · docs · accepted
- [DEC-100105](records/DEC/DEC-100105.md) Лимит на учётную запись сервиса, на каждом слое · docs · accepted
- [DEC-100106](records/DEC/DEC-100106.md) Одна учётная запись, две строки · docs · accepted
- [DEC-100107](records/DEC/DEC-100107.md) Нагрузка на своём пуле пулера, тесты через пулер · docs · accepted
- [DEC-100108](records/DEC/DEC-100108.md) 1) Образ ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie (PGDG-пакет 1.26.1, Debian, есть sh и psq… · docs · accepted
- [DEC-100109](records/DEC/DEC-100109.md) 1) Пункт 5 DEC-100108 отменён: тесты ledger держат 50/40/20/15 вызовов. atOnce открывае… · docs · accepted
- [DEC-100110](records/DEC/DEC-100110.md) Б. Свой пул пулера для фона · docs · accepted
- [DEC-100111](records/DEC/DEC-100111.md) Как в рабочем ответе · docs · accepted
- [DEC-100112](records/DEC/DEC-100112.md) Как в рабочем ответе · docs · accepted
- [DEC-100113](records/DEC/DEC-100113.md) 1) lock_timeout = WALLET_IDEMPOTENCY_WAIT только на INSERT ключа, затем TO DEFAULT. · docs · accepted
- [DEC-100114](records/DEC/DEC-100114.md) Статус решает line-service · docs · accepted
- [DEC-100115](records/DEC/DEC-100115.md) Tombstone после паузы, без надгробия в памяти · docs · accepted
- [DEC-100116](records/DEC/DEC-100116.md) Общий Redis, общие пределы, риск принят до RM-0007 · docs · accepted
- [DEC-100117](records/DEC/DEC-100117.md) Правила линии, как в рабочем ответе · docs · accepted
- [DEC-100118](records/DEC/DEC-100118.md) Забывать молчащий матч через долгую паузу · docs · accepted
- [DEC-100119](records/DEC/DEC-100119.md) 1) Исход, которого нет в линии, входит только с коэффициентом моложе LI… · docs · accepted
- [DEC-100120](records/DEC/DEC-100120.md) 1) DEC-100118: матч, о котором фид молчит дольше LINE_FORGET_AFTER (10 мин), проход за… · docs · accepted
- [DEC-100121](records/DEC/DEC-100121.md) 1) player_id = sub токена; brand_id = id единственной организации Keycloak в токене (не… · docs · accepted
- [DEC-100122](records/DEC/DEC-100122.md) 1) Redis: пользователь bff — %R~catalog:* (только чтение) и ~ratelimit:*, команды PING GET… · docs · accepted
- [DEC-100123](records/DEC/DEC-100123.md) 1) Ставки, чтения и пополнения идут REST через BFF. На старте прогона прог… · docs · accepted
- [DEC-100124](records/DEC/DEC-100124.md) 1) Realm сам задаёт client scopes basic, roles, organization (addOrganizationId) и kc-admin-api: в 26.8 без н… · docs · accepted
- [DEC-100125](records/DEC/DEC-100125.md) 1) Ошибки кошелька отвечают постоянным сообщением по коду; текст ста… · docs · accepted
- [DEC-100126](records/DEC/DEC-100126.md) Основа — PR-100240, меняются пункты 1–3: · docs · accepted
- [DEC-100127](records/DEC/DEC-100127.md) Точность частоты проверяется без Kafka и без часов. Новый TestEverySlotSendsTheQuo… · docs · accepted

## Specs

- [docs/features/stage-07-bff.md](features/stage-07-bff.md) Этап 7. BFF · edge · draft
- [docs/features/stage-08-realtime.md](features/stage-08-realtime.md) Этап 8. realtime · edge · draft
- [docs/features/stage-09-settlement.md](features/stage-09-settlement.md) Этап 9. Расчёт · betting · draft
- [docs/features/stage-10-player-and-pii.md](features/stage-10-player-and-pii.md) Этап 10. Игрок и PII · player · draft
- [docs/features/stage-11-stand-and-proof.md](features/stage-11-stand-and-proof.md) Этап 11. Стенд и доказательства · platform · draft

## Archive — Tier 3, by id only

- [ADR-100004](adr/ADR-100004-typed-contracts-protobuf-buf.md) superseded-by ADR-100005
- [docs/features/stage-01-skeleton.md](features/stage-01-skeleton.md) shipped
- [docs/features/stage-02-contracts.md](features/stage-02-contracts.md) shipped
- [docs/features/stage-03-ledger.md](features/stage-03-ledger.md) shipped
- [docs/features/stage-04-shared-packages.md](features/stage-04-shared-packages.md) shipped
- [docs/features/stage-05-bet-placement.md](features/stage-05-bet-placement.md) shipped
- [docs/features/stage-06-feed-and-line.md](features/stage-06-feed-and-line.md) shipped
