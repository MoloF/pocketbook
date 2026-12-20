---
id: MEC-REPOSITORY
rev: 20
class: canon
tier: 2
title: "Репозиторий"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-PACKAGES]
---

# Репозиторий

Монорепозиторий с общими пакетами: outbox, inbox, идемпотентность и обвязка Kafka пишутся один раз и переиспользуются всеми сервисами. Модуль Go один: `github.com/MoloF/pocketbook`.

```text
pocketbook/
  cmd/{bff,feed-simulator,line,wallet,settlement,player}/   # core
  cmd/realtime/                                             # outer contour: WebSocket push, subscription commands only
  cmd/dlq/                                                  # the DLQ command of make dlq (MEC-KAFKA)
  internal/<service>/service.go               # Config, Validate, wiring of the parts, Run through pkg/svc
  internal/<service>/<domain>/                # types and rules: stdlib, pkg/money, pkg/ids, pkg/latch, uuid; event types where a projection applies an event; pkg/pii for the masked pii.String where it holds personal data
  internal/<service>/app/                     # scenarios, one function per operation, each with its transaction
  internal/<service>/store/                   # sqlc queries and rows to domain types, uuid.UUID to pkg/ids at the boundary, where the service has a database
  internal/<service>/{grpcapi,httpapi,wsapi,events}/   # transport, where requests or events come in: to a scenario's command, an error to a code
  internal/<service>/migrations/              # the service's own SQL migrations: one directory and one goose history; a shared package has a history of its own
  internal/<service>/sqlc.yaml                # sqlc: one configuration per service; the generated query code is not in git
  internal/<service>/<service>test/           # test support the service's packages share; only tests import it
  internal/wallet/betting/                    # the bet domain
  internal/wallet/ledger/                     # the money module: its own SQL in the caller's transaction; imports neither betting nor store
  internal/wallet/{app,store,grpcapi,events}/ # scenarios Wallet, Settler, Players; the bets' queries (sqlc store/betdb); gRPC and Kafka transport
  internal/player/profile/                    # the player domain: personal fields as pii.String, status, KYC, the journal of reads
  internal/player/{app,store,grpcapi}/        # scenarios Players, personal fields sealed before a connection is taken; the player schema's queries (sqlc store/playerdb); gRPC transport
  internal/settlement/settle/                 # the settlement domain: a version of a result, an accepted bet and its payout
  internal/settlement/{app,store,events}/     # scenarios Results, Bets, Settler; the settlement schema's queries (sqlc store/settlementdb); Kafka transport
  internal/realtime/{line,personal}/          # the domains: the copy of the line, its topics, snapshots and deltas; a player's own events and whom each is for
  internal/realtime/hub/                      # in place of app/, with no transaction: one hub per instance, its topics, seq and queues under its lock
  internal/realtime/{wsapi,events}/           # transport: the WebSocket API, its handshake, connections and commands; the Kafka readers
  internal/line/line/                         # the line domain: the line in memory, the feed's descriptions, what the catalog offers; reads contract events, builds none
  internal/line/{app,catalog,events}/         # the Writer of LineUpdated; the catalog in Redis, an adapter; Kafka transport
  internal/feedsim/scenario/                  # the feed domain: the scenario of a seed, names.json, the numbers of the configuration
  internal/bff/access/                        # the BFF domain: who a verified token names, the roles, the rights table, root
  internal/bff/httpapi/                       # transport: the route table, the checks in their order, handlers that pass a request on, one table of refusals
  internal/bff/{realm,catalog,ratelimit,redisclient,grpcclient}/ # adapters: Keycloak; the catalog in Redis, read only; the counters; the Redis client; gRPC clients
  pkg/{money,ids,outbox,inbox,idem,latch,kafkax,obs,pii,standtest,ticket}/
  pkg/{svc,pgpool,grpcx,pgcheck,pagetoken}/   # process plumbing written once (MEC-PACKAGES)
  pkg/<package>/{migrations/,sqlc.yaml}       # a shared package that owns tables: its own goose history and sqlc configuration
  proto/                 # gRPC and Kafka event contracts, buf lint + buf breaking
  gen/                   # generated Go types; not in git: generated from proto/ before a build
  deploy/{compose,helm,kind}/   # the compose stand, the chart of the services, the files only kind adds
  infra/                 # Terraform of the kind stand, its table stand.yaml and check.sh (MEC-INFRA-KIND)
  load/                  # k6 scenarios and the budgets file load/healthz.budgets.json
  load/soak/                                  # the soak program's main: flags, a run's steps in order, the demo
  load/soak/{chain,load,measure,verdict,report}/   # a package per step of a run: processes, load, samples and outcome, budgets, report
  load/soak/measure/canary/                   # the canary of personal data, a measure of its own
  load/soak/{profile,harness}/                # the budgets file and its profiles; the waits and HTTP client every step shares
  load/soak/{soaktest,measure/measuretest}/   # the soak program's test support; only tests import it
  tools/                 # programs make runs and nothing deploys: tools/codestyle, tools/testcount
  testdata/              # lint fixtures, each breaking a rule on purpose (PRA-ENG-BOUNDARIES, PRA-ENG-CODE-STYLE)
  web/                   # web layer: a pnpm workspace (MEC-WEB): ui/, site/, backoffice/, e2e/ and lint/
  .github/workflows/     # CI: the workflow ci.yml
  docs/{spec,features,adr,records,runbooks}/   # the spec is Russian, ADRs and runbooks English
```

Слои сервиса — ADR-100025, `pkg/ids` в списке импортов домена — ADR-100026. Пакет появляется там, где есть что разделять: домен и сценарии — у каждого сервиса, `store/` — где есть база, транспорт — где приходят запросы или события. Зависимости идут в одну сторону, транспорт → `app/` → домен и `store/`; обе границы держит depguard с фикстурами, как только у сервиса появляются эти пакеты (PRA-ENG-BOUNDARIES). Сервисы получают раскладку по частям этапа 12 (RM-100002): wallet-service разложен по слоям в части 12c, player-service и settlement-service — в части 12d, realtime-service, line-service и feed-simulator — в части 12e, BFF — в части 12f; плоским пакетом не лежит ни один сервис. Раскладка отступает от схемы там, где схеме нечего делить. У realtime-service нет ни базы, ни транзакций, и на месте `app/` стоит `hub`: один хаб на экземпляр меняет подписки, `seq` и очереди клиентов под своей блокировкой; транспорт WebSocket — `wsapi` (DEC-100204). У line-service на месте `store/` — адаптер `catalog`: каталог в Redis, куда он переводит то, что решила предложить линия. У feed-simulator нет ни `app/`, ни транспорта: запросов и событий он не принимает, и конфигурация с паблишером лежат в корне сервиса (DEC-100203). У BFF нет ни `app/`, ни `store/`: бизнес-правил и базы у него нет, и транспорт `httpapi` сам передаёт проверенный запрос в сервис или в realm. Домен BFF `access` — кто назван проверенным токеном и что может его роль; остальное — адаптеры: `realm` к Keycloak, `catalog` и `ratelimit` к Redis через общий клиент `redisclient`, `grpcclient` к gRPC сервисов. Домен player-service держит персональные значения типом `pii.String` из `pkg/pii`, который печатает маску; ключей, `Seal` и `Open` в домене нет — поля шифруют и открывают сценарии `app/` (MEC-PII). `cmd/` — программы, которые запускают; `tools/` — программы, которые запускает `make`: проверка стиля и счёт тестов.

Программа выдержки `load/soak` разложена по шагам прогона, пакет на шаг (RM-100002, часть 12g; DEC-100205): `chain` запускает и останавливает процессы с их окружением и секретами и ведёт цепочку фида, `load` даёт нагрузку — k6, ставки и игроков через BFF, клиентов realtime-service, страницы сайта, — `measure` снимает пробы и считает итог прогона, `verdict` судит итог по бюджетам, `report` пишет отчёт. Канарейка персональных данных — свой пакет `measure/canary`; файл бюджетов и его профили читает `profile`, ожидания и HTTP-клиент, общие всем шагам, — `harness`. В пакете `main` — флаги, шаги прогона по порядку и demo (PRA-ENG-SOAK-SCENARIO). Пакет импортирует только пакеты левее себя в ряду `harness`, `profile`, `measure/canary`, `measure`, `chain`, `load`, `verdict`, `report`, `main`; `soaktest` и `measure/measuretest` импортируют только тесты.

Миграции самого сервиса лежат в его каталоге; каталога `migrations/` верхнего уровня нет. У wallet-service две схемы, `wallet` и `bet`: их миграции лежат в одной папке и применяются одной историей. У остальных сервисов с базой по одной схеме. Миграции общего пакета (outbox, inbox) лежат в самом пакете: команда миграций применяет их в схему сервиса отдельной историей, со своей таблицей версий на пакет (MEC-PACKAGES).

Миграция, которая строит индекс или проверяет ограничение на горячей таблице — ставок, проводок, игроков, — не берёт блокировку, которая останавливает запись. Индекс строит `CREATE INDEX CONCURRENTLY`; ограничение добавляется `NOT VALID`, и строки, которые уже есть, проверяет отдельный `VALIDATE CONSTRAINT`. Первое в транзакции не идёт вовсе, а второе в одной транзакции с `ALTER TABLE` держало бы его блокировку всю проверку; поэтому такой файл помечен `-- +goose NO TRANSACTION` и выполняется по оператору. Прерванный `CREATE INDEX CONCURRENTLY` оставляет индекс, у которого `indisvalid` ложен, и `IF NOT EXISTS` принял бы его за готовый: миграция перед каждым таким оператором удаляет недостроенный остаток, а прежний индекс удаляет, только проверив `indisvalid` нового. Так с RM-100001 построены индексы экранов и ограничения ручного расчёта (MEC-LEDGER, MEC-BET-STATUS, MEC-PII).

Код запросов, который sqlc генерирует из SQL, в git не хранится, как и код контрактов: его пишет тот же шаг `gen-ready`, с которого начинаются `make test`, `make lint`, `make proto` и `make load` (DEC-100070). Настройка sqlc у каждого сервиса своя, `internal/<service>/sqlc.yaml`, и знает только таблицы этого сервиса: запрос к таблице чужого сервиса не скомпилируется. У общего пакета с таблицами настройка тоже своя, `pkg/<package>/sqlc.yaml`. Схему миграции не создают, поэтому рядом с настройкой лежит файл `sqlc_schema.sql` в одну строку `CREATE SCHEMA`; он нужен только sqlc и к базе не применяется (DEC-100071). На свежем клоне сервис не собирается, пока код не сгенерирован.

Доменный пакет сервиса не импортирует пакеты других сервисов, и линтер проверяет это в CI. Версия Go — последняя стабильная на момент старта проекта.

## Библиотеки

| Задача | Библиотеки |
| --- | --- |
| PostgreSQL | pgx, sqlc |
| Kafka | franz-go |
| Redis | go-redis (`github.com/redis/go-redis/v9`) |
| gRPC и контракты | grpc-go, buf |
| Деньги | shopspring/decimal поверх `numeric(36,18)` |
| Вход и роли | Keycloak; в BFF проверка JWT через go-oidc |
| Миграции | goose |
| Конфигурация из окружения | caarlos0/env: структура с тегами, правила на значения в методе `Validate()` |
| Тесты | testcontainers-go, встроенный фаззинг, `-race` |
| Логи и телеметрия | slog, OpenTelemetry |
| WebSocket | coder/websocket |
| Веб-слой | React 19, React Router 8, Vite, Vitest, Playwright с axe; ESLint и stylelint; шрифты — пакеты fontsource; `/metrics` сервера сайта пишется без библиотеки, без prom-client |

## Команды

`make up`, `down`, `test`, `lint`, `proto`, `migrate`, `load`, `infra-up`, `infra-down` работают с первого этапа и не ломаются позже (PRA-ENG-MAKE); `make e2e` и `make demo` — с этапа 11 (RM-100001), `make style` — с этапа 12 (RM-100002).

- `make up` после готовности стенда объявляет топики (MEC-INFRA) и применяет миграции тем же `make migrate`; повторный `make migrate` ничего не применяет (DEC-100076).
- `make migrate` подключается так же, как сервис: под ролью сервиса, по его строке подключения (`WALLET_POSTGRES_DSN` у wallet-service). В строке пароль, поэтому она приходит через окружение и не попадает в командную строку (DEC-100063). Для каждого сервиса сначала применяются истории его общих пакетов, затем его собственная (MEC-PACKAGES). Переменная `MIGRATIONS_ROOT` называет дерево, из которого берутся миграции; по умолчанию это сам репозиторий. Последним шагом, после миграций, команда даёт настройки брендам стенда из `deploy/compose/wallet/brands.sql` (MEC-INFRA, DEC-100175) — только с деревом самого репозитория: файлу нужны его таблицы. С другим деревом она применяет его миграции без этого шага и говорит, что он ждёт `make migrate` этого дерева. Бренд с настройками повтор не трогает; неудачный шаг валит команду.
- `make test` требует Docker: тесты поднимают PostgreSQL, Kafka и Redis в контейнерах (PRA-ENG-TESTS-WITH-CODE).
- `make test` пропускает вывод `go test -race -json ./...` через `tools/testcount`: тот печатает его как обычный `go test` и падает, если прошедших тестов и подтестов меньше `PASSED_TESTS_BASELINE` в `Makefile`. Изменение, которое убирает тесты нарочно, снижает это число в том же коммите (PRA-STYLE-TEST-NAMES).
- `make lint` начинается с `make style` — стиля Go-кода в шести проверках с фикстурами (PRA-ENG-CODE-STYLE): golangci-lint с `.golangci.style.yml` и `.golangci.style-tests.yml`, поиск глушащих директив, dupl, поиск номеров процесса, `tools/codestyle` и длина файла. Каталоги из `STYLE_EXCEPTIONS` в `Makefile` он пропускает; после этапа 12 список пуст, каталог входит в него только решением владельца, а запись, в каталоге которой нет своих Go-файлов, роняет шаг (PRA-STYLE-CHECKS).
- `make lint` и `make test` идут и по `web/` (раздел «Веб-слой»), поэтому им нужны pnpm и Node из `web/.nvmrc`.
- `make load` с RM-100001 собирает и сервер сайта, `pnpm --dir web/site run build`, и запускает его в прогоне со ставками, а с 11e собирает и back-office, `pnpm --dir web/backoffice run build`, — его отдаёт прокси (MEC-INFRA); поэтому ему тоже нужны pnpm и Node (PRA-ENG-SOAK-SCENARIO).
- `make e2e` — `make load PROFILE=e2e`: профиль e2e программы выдержки гоняет тесты `web/e2e` против стенда `make up` (MEC-WEB, раздел «e2e»); `E2E_GREP` — шаблон имён тестов без пробела. Браузер ставится один раз: `pnpm --dir web/e2e exec playwright install chromium`.
- `make demo` — `make load PROFILE=demo`: вся система для ручной проверки — сервисы, сайты обоих брендов и back-office за прокси стенда `make up` — без нагрузки и бюджетов, до Ctrl+C (PRA-ENG-SOAK-SCENARIO, раздел «Профиль demo»).

## Веб-слой

`web/` — рабочее пространство pnpm (DEC-100161, MEC-WEB). Версии закреплены: pnpm — `packageManager` в `web/package.json`, 12.29.0; Node — `web/.nvmrc`, 26.15.0, и `engines` того же файла, `>=26.15.0 <27`; пакеты — `web/pnpm-lock.yaml`, и `make` ставит их с `--frozen-lockfile`. Пакетов четыре: `web/ui` — токены, шрифты, компоненты, деньги, клиент BFF и общее сайта и back-office: подписи каталога, настройки бренда, статус и выплата ставки; `web/site` — сайт с SSR; `web/backoffice` — SPA back-office; `web/e2e` — тесты Playwright 1.66.0 в Chromium через прокси стенда. `node_modules`, сборки сайта и back-office, типы маршрутов React Router, логи и следы прогонов e2e в git не попадают.

Типы пакеты проверяют TypeScript 7 (`tsc --noEmit`, у сайта и back-office после `react-router typegen`). В корне `web/` стоит TypeScript 6 только для парсера ESLint `@typescript-eslint/parser`: его диапазон версий TypeScript 7 не принимает, а типов ни одно правило линта не читает. Шрифты Inter и Unbounded — переменные шрифты `@fontsource-variable/inter` и `@fontsource-variable/unbounded`, которые сборка сайта кладёт рядом со своими файлами: сайт не ходит за шрифтами на чужой источник. Метрики сервера сайта — немного постоянных рядов, и `/metrics` пишется руками, без prom-client.

pnpm не ставит версию пакета моложе своего минимального возраста релиза (`minimumReleaseAge`). Восемь закреплённых версий моложе него и названы в `minimumReleaseAgeExclude` файла `web/pnpm-workspace.yaml`: `@types/react@19.3.4` и семь пакетов `@typescript-eslint/*@8.76.0` — `parser`, `project-service`, `scope-manager`, `tsconfig-utils`, `types`, `typescript-estree`, `visitor-keys`. Исключение временное: когда версиям исполнится этот возраст, список убирают.

`make lint`, `make test`, `make load`, `make e2e` и `make demo` начинаются с шага `web-ready`: Node другой старшей версии, чем в `web/.nvmrc`, останавливает команду с сообщением, как переключиться, — pnpm о чужом `engines` только предупреждает, а CI берёт Node из `web/.nvmrc`; без pnpm команда говорит, что поставить, и тоже падает. Затем шаг ставит пакеты, а `make lint` и `make test` зовут `lint` и `test` каждого пакета, у которого они есть; линт пакета — проверка его типов. После них `make lint` гонит ESLint и stylelint по всему `web/` и проверяет, что каждая фикстура `web/lint/fixtures` отвергнута ровно столько раз, сколько нарушает правила (PRA-ENG-BOUNDARIES).

## Порядок работ

Тринадцать этапов плана — документы `docs/features/stage-NN-*.md`: `RM-0001`…`RM-0010`, этап 11 `RM-100001`, этап 12 `RM-100002` и этап 13 `RM-0011`; критерии готовности этапа — его разделы `AC-NN`. Этапы 1–7 доводят ставку от REST-запроса до проводки в ledger, этапы 8–13 добавляют realtime, расчёт, PII, сайт и back-office, структуру кода и доказательства.

## CI

Workflow один — `ci`, файл `.github/workflows/ci.yml`. В нём четыре задания:

- `checks` — линтер со стилем кода, границами импортов и проверками Terraform и чарта, тесты с `-race` и их счётом, контракты buf, линт с фикстурами и тесты `web/`. Тестам нужен Docker раннера: они сами поднимают и убирают контейнеры PostgreSQL, Kafka и Redis. pnpm — из `packageManager` в `web/package.json`, Node — из `web/.nvmrc`, хранилище pnpm кэшируется по `web/pnpm-lock.yaml`;
- `stand` — стенд с миграциями, нагрузка и выдержка; kind оно не поднимает. С RM-100001 нагрузка собирает и запускает сервер сайта, поэтому `stand` ставит pnpm и Node так же, как `checks`; лог сайта и итог k6 его страниц уходят с отчётами;
- `web-e2e` — с RM-100001, рядом со `stand` на своём стенде, не дольше 45 минут: `make up`, браузер Playwright с его системными библиотеками, кэш браузера по `web/pnpm-lock.yaml`, `make e2e`. Трассы упавших тестов, журнал прокси, отчёт и логи профиля e2e — `load/reports/e2e-*` — уходят артефактом `web-e2e` при любом исходе, и после отмены тоже, как отчёты `stand`;
- `kind` — с RM-0011, рядом со `stand` на своём раннере, не дольше 75 минут: полный стенд kind — `make infra-up` дважды с проверкой стенда, минута k6 через прокси, `make infra-down` дважды; при провале — поды и события кластера (DEC-100155, MEC-INFRA-KIND).

Миграции в `stand` применяются дважды (DEC-100076). Первый проход — с нуля: `make up` поднимает стенд и применяет миграции ветки, а шаг «A second make migrate applies nothing» падает, если повторный `make migrate` что-то применил в любой из историй. Второй проход идёт только на pull request — поверх `main`: новый стенд получает миграции `main` из копии её дерева (`MIGRATIONS_ROOT`), без настроек брендов, затем обычный `make migrate` применяет то, что добавила ветка, и настройки брендов. Миграция ветки, которая работает только на пустой базе, падает здесь.

Ещё несколько шагов `stand` сверяют стенд после первого прохода: таблицы общих пакетов лежат в схеме сервиса, а в `public` их нет; сообщение в необъявленный топик этот топик не создаёт; пользователи ACL и настройки Redis живого стенда — те, что объявлены в его файлах (MEC-INFRA-REDIS).

Ключ кэша сборки Go в `checks` следует и за файлами `**/*.sql`, и за `internal/*/sqlc.yaml` и `pkg/*/sqlc.yaml`: код запросов генерируется из них во время прогона.

На каждом pull request все задания идут целиком, что бы он ни менял (DEC-100006). Push в `main` запускает те же задания, кроме push, который меняет только спеку — `docs/**` и `CLAUDE.md`: подтверждения хаба приходят отдельными коммитами и прогон не запускают (DEC-100039). Список называет то, что пропускается, поэтому любой другой путь, в том числе неизвестный, запускает все задания.

Свидетельство того, что критерии этапа проходят в CI (PRA-ENG-STAGE-GATE), — прогон pull request этапа; отсутствие прогона на коммите спеки свидетельством не является.

Выбор заданий по затронутым сервисам отложен до тех пор, пока в CI не появится второй сервис или второй профиль выдержки; полного прогона по расписанию нет (DEC-100039).

Предел самого GitHub: при push, меняющем больше 3000 файлов, фильтр судит по первым 3000, и push с изменением вне списка теоретически мог бы остаться без прогона; при нынешнем размере репозитория это недостижимо, а код попадает в `main` через pull request, где фильтра нет.
