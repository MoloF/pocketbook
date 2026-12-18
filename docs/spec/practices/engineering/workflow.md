---
id: PRA-ENG-WORKFLOW
class: canon
tier: 2
title: "Разработка: правила работы"
owner: molof
reviewed: 2026-12-09
scope: [practices]
disciplines: [engineering]
---

# Разработка: правила работы

Правила, по которым идёт каждый этап плана. Правило цитируют по ID.

## Один этап, одна ветка, один pull request {#PRA-ENG-ONE-STAGE-ONE-PR}

Этап закрывается одним pull request. В описании PR перечислены критерии этапа и тесты, которые их проверяют.

## Следующий этап ждёт зелёного CI {#PRA-ENG-STAGE-GATE}

Следующий этап не начинается, пока критерии предыдущего не проходят в CI. Каждый критерий оформлен автоматическим тестом, кроме помеченных как ручная проверка.

## Тесты вместе с кодом {#PRA-ENG-TESTS-WITH-CODE rev=3}

Table-driven, интеграционные на testcontainers, `-race` всегда включён.

Тест, которому нужны база или Kafka, идёт на настоящих PostgreSQL и Kafka. Контейнеры одни на тестовый пакет; образы, команда запуска PostgreSQL и окружение брокера те же, что у стенда, и тест это сверяет. База собирается как на стенде: сценарий инициализации стенда, затем миграции библиотекой goose под ролью сервиса, в порядке `make migrate` — истории общих пакетов, затем история сервиса. Каждый тест получает свою базу копией шаблона и свои топики и подключается под ролью сервиса, а не администратором (DEC-100075).

Обвязка — пакет `pkg/standtest`, его импортируют только тесты; одна его функция служит `TestMain` пакета: поднимает контейнеры, гонит тесты, убирает контейнеры и после этого ищет оставшиеся горутины. Пакет знает стенд и не знает сервисов: какие миграции применить, называет тестовый пакет (DEC-100084, DEC-100098).

Тесты не ждут по времени в надежде, что событие произошло. «Убитый» relay — это отправитель теста, который отправил и не вернулся; ребаланс, пауза партиции и заполненная очередь узнаются по сигналам потребителя.

Без Docker такие тесты падают, а не пропускаются: `make test` сначала проверяет Docker. Непроверенный критерий не должен выглядеть проверенным.

## Ничего сверх рамок {#PRA-ENG-SCOPE}

Никаких абстракций «на вырост» и сервисов, которых нет в плане. Идея за пределами рамок записывается карточкой в поток «Идеи вне рамок» и не реализуется.

## Неясность решается простейшим вариантом {#PRA-ENG-SIMPLEST-CHOICE}

Ответ ищется в каноне. Если его нет, агент выбирает простейший вариант, продолжает работу и поднимает выбор решением в очередь хаба; подтверждённый владельцем, он становится записью `DEC-NNNN`.

## Чистота репозитория {#PRA-ENG-CLEAN-REPO rev=2}

В репозиторий не попадают код и названия из рабочих проектов владельца: переносятся приёмы, а не файлы. Секретов в коде нет, локальные значения лежат в `.env.example`.

Пароля нет и среди значений по умолчанию: у строки подключения к базе значения по умолчанию в коде нет, даже с паролем локального стенда. Значение живёт только в `.env.example` и в окружении; без переменной сервис останавливается при старте с понятной ошибкой (DEC-100060).

## Границы проверяет линтер {#PRA-ENG-BOUNDARIES rev=10}

`pkg/` не импортирует `internal/`; сервис не импортирует `internal/` другого сервиса; `ledger` не импортирует ни `betting`, ни `store` ставок; в BFF нет клиентов Kafka и PostgreSQL — ни драйвера, ни общих пакетов с таблицами `pkg/idem`, `pkg/inbox`, `pkg/outbox`, ни блоков `pkg/pgpool` и `pkg/pgcheck`; в realtime-service нет клиентов Redis, PostgreSQL и gRPC, ни этих общих пакетов и блоков, ни `pkg/grpcx` (MEC-REALTIME); в settlement-service нет клиентов Redis и gRPC, ни `pkg/grpcx` (MEC-SETTLEMENT); в player-service нет клиента Redis: копия профиля лежала бы там незашифрованной рядом с данными других сервисов (MEC-PII). `internal/` импортирует только свой сервис и тесты `e2e/*_test.go`: они проводят запрос через два сервиса в одном процессе. Файл в `e2e/`, который не тест, держит правило, как любой другой. Нарушение роняет CI.

Что линтер нарушение действительно ловит, доказывает фикстура в `testdata/boundaries`: пакет, который нарушает границу нарочно; `make lint` падает, если правило не отвергло свою фикстуру по имени. Фикстуры есть у шестнадцати правил, их список — `BOUNDARY_FIXTURE_RULES` в `Makefile`: `pkg-no-internal`, `ledger-no-betting`, `domain-no-clients`, `transport-no-database`, `line-own-internal-only`, `feed-simulator-own-internal-only`, `bff-no-kafka`, `bff-no-postgres`, `realtime-own-internal-only`, `realtime-no-redis-postgres-grpc`, `settlement-own-internal-only`, `settlement-no-redis-grpc`, `player-own-internal-only`, `player-no-redis`, `bff-transport-no-redis` и `internal-in-services-and-e2e-tests-only`. Фикстура правила, которое запрещает несколько пакетов, импортирует каждый из них, и `make lint` считает отказы — 75 на все фикстуры (`BOUNDARY_FIXTURE_IMPORTS`): пакет, выпавший из правила, оставил бы свой импорт непойманным, хотя имя правила среди отказов осталось бы. Строка импорта даёт одну находку, даже если её запрещают два правила. Шаги фикстур видят каждый отказ: `.golangci.yml` снимает пределы golangci-lint по умолчанию — 50 находок на линтер и 3 с одним текстом (`max-issues-per-linter: 0`, `max-same-issues: 0`), — иначе счёт упёрся бы в предел, а не в правило.

Слои сервиса (ADR-100025) держит прежде всего сам Go: импорт против стрелки транспорт → `app/` → домен и `store/` замыкает цикл импортов, и такой код не соберётся. depguard держит то, чего цикл не покажет: доменный пакет не импортирует клиентов — pgx, franz-go, grpc, net/http и go-redis (`domain-no-clients`), — а транспорт не импортирует ни pgx, ни `store`, ни пакетов sqlc, и его тесты тоже (`transport-no-database`). Файлы правил называют пакеты по мере того, как до них доходят части этапа 12 (RM-100002): с 12c — `internal/wallet/betting`, `grpcapi` и `events`; с 12d — `internal/player/profile` и `internal/player/grpcapi`, `internal/settlement/settle` и `internal/settlement/events`, а транспорту обоих сервисов `transport-no-database` запрещает их `store` вместе с пакетом sqlc под ним; с 12e — домены `internal/realtime/line`, `internal/realtime/personal`, `internal/line/line` и `internal/feedsim/scenario` и транспорт `internal/line/events`, которому `transport-no-database` запрещает и `internal/line/catalog`: каталог в Redis транспорт не пишет, его синхронизирует из линии сервис. Транспортов realtime-service, `wsapi` и `events`, в `transport-no-database` нет: базы у сервиса нет, и всё, что правило запретило бы им, всему сервису уже запрещают `realtime-no-redis-postgres-grpc` и `realtime-own-internal-only`. С 12f — домен BFF `internal/bff/access` в `domain-no-clients`, а транспорту HTTP BFF `internal/bff/httpapi` своё правило `bff-transport-no-redis` запрещает go-redis: в Redis транспорт ходит только через читатель каталога и счётчики; его тестов правило не касается — они пишут каталог и смотрят ключи счётчиков, как line-service и оператор. В `transport-no-database` BFF нет: базы у него нет, и pgx с общими пакетами таблиц всему сервису запрещает `bff-no-postgres`. Фикстура домена settlement-service не импортирует grpc и go-redis: их во всём сервисе отвергает `settlement-no-redis-grpc`, и потерю этих пакетов правилом `domain-no-clients` счёт бы не заметил — её ловит фикстура домена wallet-service. Фикстура домена player-service импортирует все пять клиентов; go-redis домену запрещает и `player-no-redis`, и этот импорт считается один раз. Фикстуры двух доменов realtime-service по той же причине, что у settlement-service, импортируют только franz-go и net/http: pgx, grpc и go-redis всему сервису запрещает `realtime-no-redis-postgres-grpc`. Фикстуры доменов line-service и feed-simulator импортируют все пять клиентов, фикстура транспорта line-service — pgx и `internal/line/catalog`. Фикстура домена BFF импортирует grpc, net/http и go-redis — pgx и franz-go всему сервису запрещают `bff-no-postgres` и `bff-no-kafka`, — фикстура его транспорта — go-redis.

Обвязка процесса написана один раз в `pkg/` (MEC-PACKAGES), и повторить её в сервисе не даёт forbidigo: в продакшн-коде `internal/` и `cmd/` сервисов (`cmd/dlq` — инструмент, не сервис) он отвергает `signal.NotifyContext`, `pgxpool.New`, `pgxpool.NewWithConfig`, `grpc.NewServer` и `kadm.NewClient` — сигналы ловит `svc.Main`, пул открывает `pkg/pgpool`, сервер gRPC делает `pkg/grpcx`, концы партиций берёт `kafkax.Reader`. Фикстура `testdata/plumbing` делает эти вызовы в `internal/` и в `cmd/`, 6 в сумме (`PLUMBING_FIXTURE_CALLS`), и `make lint` падает, если forbidigo отверг не каждый.

Так же фикстурами в `testdata/` — `thresholds`, `comments`, `suppressions`, `clones`, `processnumbers`, `codestyle`, `filelength` — `make style`, первый шаг `make lint`, доказывает, что его проверки стиля кода ловят нарушение (PRA-STYLE-CHECKS).

С RM-100001 те же границы держит линтер веб-слоя (MEC-WEB). ESLint по всему `web/` запрещает:

- клиентов PostgreSQL, Kafka, Redis и gRPC — `pg`, `postgres`, `kafkajs`, `node-rdkafka`, `@confluentinc/kafka-javascript`, `ioredis`, `redis`, `grpc`, пути под ними и пакеты `@redis/*`, `@grpc/*`, `@connectrpc/*` — статическим импортом (`no-restricted-imports`), `import()` и `require` (`no-restricted-syntax`): сервер сайта ходит только в BFF (RULE-BFF-ONLY);
- деньги числом с плавающей точкой: `parseFloat` и `Number.parseFloat`, вызов `Number(` и `new Number(`, и они же через `globalThis`, `window` и `self`;
- цвет в строке и шаблоне кода: hex из 3, 4, 6 и 8 знаков, `rgb(`, `rgba(`, `hsl(`, `hsla(`.

stylelint запрещает в CSS hex, именованные цвета и `rgb()`, `rgba()`, `hsl()`, `hsla()` везде, кроме `web/ui/tokens.css`, который пишется из `tokens.json`. Фикстуры лежат в `web/lint/fixtures`, и `make lint` краснеет, если отказов по правилу не ровно столько, сколько записано в `web/lint/fixtures.ts`: `imports.ts` — 17 `no-restricted-imports` и 3 `no-restricted-syntax`; `numbers.ts` — по одному `no-restricted-globals` и `no-restricted-properties` и 4 `no-restricted-syntax`; `colours.tsx` — 8 `no-restricted-syntax`; `colours.module.css` — 2 `color-no-hex`, 4 `function-disallowed-list` и 1 `color-named`. Каждый запрещённый пакет и каждая форма цвета стоят в фикстуре, поэтому правило, переставшее ловить одну из них, меняет счёт.

## Команды работают с первого этапа {#PRA-ENG-MAKE}

`make up`, `down`, `test`, `lint`, `proto`, `migrate`, `load`, `infra-up`, `infra-down` работают с первого этапа и не ломаются позже.

## Документация идёт с кодом {#PRA-ENG-DOCS}

После каждого этапа обновляется README: что работает, как запустить, какие числа получены. ADR пишется в том же PR, что и решение, и называет раздел канона, который оно меняет.

## Код для чтения {#PRA-ENG-READABLE}

Владелец ревьюит каждый PR и должен уметь объяснить любой файл. Простой явный код важнее короткого.

## Язык {#PRA-ENG-LANGUAGE rev=3}

Код, комментарии, сообщения коммитов, ADR, runbooks и README — на английском. Спека в `docs/spec`, `docs/features`, `docs/records` и `CLAUDE.md` — на русском. На языке спеки остаются также названия в `specengine.toml` и заголовок записи, который SpecEngine цитирует в теле своего коммита. На языке интерфейса, по-русски, — тексты сайта и back-office в каталогах строк `web/*/app/i18n/` и вымышленные названия команд и лиг в файле данных сценария фида (MEC-WEB): в коде компонентов русских строк нет, только ключи каталога. Это три исключения из RULE-ENGLISH-IN-CODE. Всё, что человек или агент пишет для коммита, включая обоснование предложения, — на английском.

## Параметры живут в конфигурации {#PRA-ENG-DEFAULTS}

Значения из таблиц «Значения по умолчанию» механизмов выносятся в конфигурацию; менять их можно без пересмотра архитектуры.
