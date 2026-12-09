---
id: MEC-REPOSITORY
rev: 6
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
  internal/<service>/{domain,app,adapters}/   # projections live here, per service
  internal/<service>/migrations/              # the service's own SQL migrations: one directory and one goose history; a shared package has a history of its own
  internal/wallet/{betting,ledger}/           # two modules, one transaction; ledger never imports betting
  pkg/{money,outbox,inbox,idem,latch,kafkax,obs,pii}/
  proto/                 # gRPC and Kafka event contracts, buf lint + buf breaking
  gen/                   # generated Go types; not in git: generated from proto/ before a build
  deploy/{compose,helm}/
  infra/                 # Terraform
  load/                  # k6 scenarios
  .github/workflows/     # CI: the workflow ci.yml
  docs/{spec,features,adr,records,runbooks}/   # the spec is Russian, ADRs and runbooks English
```

Миграции самого сервиса лежат в его каталоге; каталога `migrations/` верхнего уровня нет. У wallet-service две схемы, `wallet` и `bet`: их миграции лежат в одной папке и применяются одной историей. У остальных сервисов с базой по одной схеме. Миграции общего пакета (outbox, inbox) лежат в самом пакете: команда миграций применяет их в схему сервиса отдельной историей, со своей таблицей версий на пакет (MEC-PACKAGES).

Доменный пакет сервиса не импортирует пакеты других сервисов, и линтер проверяет это в CI. Версия Go — последняя стабильная на момент старта проекта.

## Библиотеки

| Задача | Библиотеки |
| --- | --- |
| PostgreSQL | pgx, sqlc |
| Kafka | franz-go |
| gRPC и контракты | grpc-go, buf |
| Деньги | shopspring/decimal поверх `numeric(36,18)` |
| Вход и роли | Keycloak; в BFF проверка JWT через go-oidc |
| Миграции | goose |
| Конфигурация из окружения | caarlos0/env: структура с тегами, правила на значения в методе `Validate()` |
| Тесты | testcontainers-go, встроенный фаззинг, `-race` |
| Логи и телеметрия | slog, OpenTelemetry |
| WebSocket | coder/websocket |

## Команды

`make up`, `down`, `test`, `lint`, `proto`, `migrate`, `load`, `infra-up`, `infra-down` работают с первого этапа и не ломаются позже (PRA-ENG-MAKE).

## Порядок работ

Одиннадцать этапов плана — документы `docs/features/stage-NN-*.md` с ID `RM-0001`…`RM-0011`; критерии готовности этапа — его разделы `AC-NN`. Этапы 1–7 доводят ставку от REST-запроса до проводки в ledger, этапы 8–11 добавляют realtime, расчёт, PII и доказательства.

## CI

Workflow один — `ci`, файл `.github/workflows/ci.yml`. В нём два задания:

- `checks` — линтер с границами импортов и проверками Terraform, тесты с `-race`, контракты buf;
- `stand` — стенд, нагрузка и выдержка, кластер kind.

На каждом pull request оба задания идут целиком, что бы он ни менял (DEC-100006). Push в `main` запускает те же задания, кроме push, который меняет только спеку — `docs/**` и `CLAUDE.md`: подтверждения хаба приходят отдельными коммитами и прогон не запускают (DEC-100039). Список называет то, что пропускается, поэтому любой другой путь, в том числе неизвестный, запускает оба задания.

Свидетельство того, что критерии этапа проходят в CI (PRA-ENG-STAGE-GATE), — прогон pull request этапа; отсутствие прогона на коммите спеки свидетельством не является.

Выбор заданий по затронутым сервисам отложен до тех пор, пока в CI не появится второй сервис или второй профиль выдержки; полного прогона по расписанию нет (DEC-100039).

Предел самого GitHub: при push, меняющем больше 3000 файлов, фильтр судит по первым 3000, и push с изменением вне списка теоретически мог бы остаться без прогона; при нынешнем размере репозитория это недостижимо, а код попадает в `main` через pull request, где фильтра нет.
