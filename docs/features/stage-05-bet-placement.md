---
id: RM-0005
rev: 5
class: spec
status: shipped
shipped: "2026-12-11"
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
- Валюта в запросах кошелька: в ставку, пополнение и чтение баланса добавляется поле валюты, чтение умеет вернуть все балансы; поля в контрактах только добавляются (DEC-100077, п. 4).
- Активная валюта игрока: поле `currency` события `PlayerUpdated` значит «активная валюта», проекция игрока хранит её и переключает по событию (DEC-100077, п. 3).
- Валюты и лимиты: допустимые валюты — список в конфигурации, неизвестная — отказ; границы ставки и дневной лимит считаются в каждой валюте отдельно, одними числами (DEC-100077, п. 5–6).
- Фон сервиса — relay outbox, сверка ledger, потребитель `player.events`, очистка ключей — на своём алиасе PgBouncer `wallet_worker`, чтобы не отнимать соединений у приёма ставок (DEC-100110).
- Пункты, перенесённые из T-0009: выдержка валится, если PgBouncer перезапустился; тест изоляции доказывает слой PostgreSQL; ожидание соединения в каждом пуле судится бюджетом.

## Не входит

Расчёт и возврат ставки (RM-0009); REST и права (RM-0007). Размер пула соединений wallet-service отдельной переменной конфигурации появляется раньше этапа, вместе с PgBouncer и лимитами роли (DEC-100105).

## Опирается на

MEC-BET-PLACEMENT, MEC-BET-STATUS, MEC-IDEMPOTENCY, MEC-PROJECTIONS, MEC-LEDGER.

## Решения этапа

ADR в том же pull request (PRA-ENG-DOCS): ADR-100012 — горячий путь, варианты A–D и выбор A; ADR-100013 — статус ставки, защёлки и колонка `status` как проекция.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Один ключ — одна ставка {#AC-01 done=true}

50 параллельных `PlaceBet` с одним ключом дают одну ставку и один холд.

### Каждый код отказа покрыт тестом {#AC-02 done=true}

Для каждого кода отказа из MEC-BET-PLACEMENT есть тест, который его получает.

### Ставка, холд и события атомарны {#AC-03 done=true}

Ставка, холд и события появляются вместе или не появляются вовсе.

## Реализация

Этап слит в `main` одним pull request: [#10](https://github.com/MoloF/pocketbook/pull/10), 2026-12-11, способом rebase, двенадцать коммитов `c3039bf`…`536b09f`. Дерево `536b09f` совпадает с деревом проверенного коммита ветки `c5b2929`. Проверка pull request — [прогон CI 48688911108](https://github.com/MoloF/pocketbook/actions/runs/48688911108) на `c5b2929`: итог `success`, задание `checks` (4 мин 51 с) и задание `stand`, запущенное дважды (13 мин 28 с и 9 мин 35 с), оба раза успешно. После слияния на `main` зелёный [прогон 48692270000](https://github.com/MoloF/pocketbook/actions/runs/48692270000). Ревью принято на втором круге; тестер испортил код шестнадцать раз, и каждую порчу поймал хотя бы один тест.

### Что построено

| Что | Где |
| --- | --- |
| `PlaceBet` одной транзакцией: ключ, проверки по проекциям, строка дня, холд, ставка, события, ответ; `GetBet`, `ListBets` по страницам, `GetBalance` и `Deposit` с валютой | `internal/wallet/betting` |
| Схема `bet`: `bets`, `bet_selections`, `player_projection`, `player_daily_stakes` с ограничениями; версия счёта `wallet.accounts.version` | `internal/wallet/migrations` |
| Условный переход и статус по приоритету | `pkg/latch` |
| Таблица ключей, обёртка обработчика, очистка истёкших ключей, проверка при старте, набор `idemtest` | `pkg/idem` |
| Сервер gRPC с health, сроком вызова по умолчанию и спаном на вызов; два пула; relay, сверка, потребитель `player.events` и очистка ключей на пуле фона; читатель `line.odds` и готовность | `internal/wallet/app` |
| Версия баланса и чтение балансов по валютам | `internal/wallet/ledger` |
| Поля валюты, `balances`, коды ошибок и версии событий в комментариях контрактов | `proto/pocketbook/wallet/v1`, `proto/pocketbook/bet/v1` |
| Стенд: схема `bet`, алиас `wallet_worker`, лимиты 42 / 104 / 44, `max_client_conn` 170, DLQ-топики `player.events.dlq` и `line.odds.dlq`, переменные сервиса | `deploy/compose`, `.env.example`, `Makefile` |
| Стенд тестов: лимиты и порчи для `wallet_worker`, тест изоляции, PgBouncer стенда для одного теста | `pkg/standtest` |
| Выдержка: ставки по gRPC, линия и игроки от программы, события, проверка по базе, тридцать один бюджет, ожидание каждого пула и рестарт PgBouncer | `load/soak`, `load/healthz.budgets.json` |
| CI: алиас `wallet_worker` и `CONNECTION LIMIT` 44 на живом стенде, четыре истории миграций, таблицы схемы `bet` | `.github/workflows/ci.yml` |
| Разделы о приёме ставки, пулах и числах выдержки | `README.md` |

### Чем проверены критерии

Тесты идут в `make test` на настоящих PostgreSQL, PgBouncer и Kafka в контейнерах.

| Критерий | Тесты |
| --- | --- |
| AC-01 | `TestOneKeyOneBet` в `internal/wallet/betting`: одна ставка, один холд, одна строка ключа, одно `BetAccepted` в outbox; каждый ответ — та же ставка или `ABORTED` |
| AC-02 | `TestEveryRefusalIsAnsweredAndStored`, `TestTheEdgesThatLetABetIn`, `TestErrorsThatAreNotStored` в `internal/wallet/betting` |
| AC-03 | `TestPlacementIsOneTransaction` в `internal/wallet/betting`: транзакция обрывается после каждого шага с записью |

Сверх критериев:

- Схема: `TestTheDatabaseRefusesAWrongRow` — каждую неверную строку плана отвергает база, а не код.
- Проекции и статус: `TestPlayerStatesInAnyOrderGiveOneProjection`, `TestLineStatesInAnyOrderGiveOneState`, `TestNoBetsBeforeTheLineIsReadUpToDate`, `TestLagOfTheLine`, `TestStatusOfABetComesFromItsLatches`; тесты `pkg/latch`.
- Конкуренция одного игрока: `TestBetsOfOnePlayerAtOnceKeepTheDailyLimit`, `TestBetsOfOnePlayerAtOnceAllPass` — ставки с разными ключами ждут друг друга без 409.
- Пулы: `TestBackgroundCannotTakeTheConnectionsOfBets` в `internal/wallet/app`, `TestLimitsOfTheStand` в `pkg/standtest`.
- Версии: `TestEventsCarryTheirVersions`, `TestEveryChangeOfABalanceRaisesItsVersionByOne`.
- Вызов gRPC: `TestACallWithoutADeadlineGetsTheDefaultOne`, `TestACallWaitingForAConnectionEndsByTheDefaultDeadline`, `TestTheSpanOfACallIsAnErrorOnlyWhenTheServerFailed`, `TestEveryCallIsASpanOfItsCaller`.
- `idemtest` идёт в тестах `pkg/idem` и на схеме wallet-service.

### Перенос из T-0009

- Итог `SHOW STATS`, пошедший назад между пробами, валит выдержку с причиной «PgBouncer перезапущен»: `TestARestartOfPgBouncerFailsTheRun` в `load/soak`.
- После прогрева второй клиент роли b получает новое серверное соединение, пока a держит всё, а пропавшая строка `SHOW STATS` валит тест: `TestRoleThatTookAllItsConnectionsDoesNotHoldUpAnother` в `pkg/standtest`.
- Ожидание на транзакцию судится бюджетом `pgbouncer_wait_per_xact_ms` в каждом пуле (PRA-STAB-SOAK).

### Числа выдержки

Профиль soak: 100 запросов/с к `/healthz`, 50 ставок/с по gRPC, 20 чтений/с, 100 состояний линии/с на 500 исходах, 1 состояние игрока/с на 100 игроках, 5 минут. Два прогона подряд на одной сборке, на ноутбуке (darwin/arm64, 14 ядер): `soak-20261211T005619Z` и `soak-20261211T010142Z`. Оба прошли все тридцать один бюджет и требование ответов сценария. Отчёты приложены к задаче T-0010, числа есть в описании pull request #10; в git каталога `load/reports` нет.

| Мера | Прогон 1 | Прогон 2 | Бюджет |
| --- | --- | --- | --- |
| Ставки, доля целевой частоты | 15000, 100% | 15000, 100% | не меньше 95% |
| Принято / `ODDS_CHANGED` / `MARKET_SUSPENDED` / `INSUFFICIENT_FUNDS` / `LIMIT_EXCEEDED` / `PLAYER_BLOCKED` | 8673 / 570 / 1317 / 269 / 2328 / 1843 | 8214 / 545 / 1354 / 241 / 1975 / 2671 | каждый ответ хоть раз |
| Ключи повторно / из них `ABORTED` | 1489 / 0 | 1537 / 0 | — |
| Ошибки ставок / нарушения идемпотентности | 0 / 0 | 0 / 0 | 0 / 0 |
| `PlaceBet` p50 / p95 / p99 / худшая, мс | 6,93 / 12,4 / 14,8 / 51,9 | 6,78 / 12,6 / 14,8 / 37,3 | 20 / 50 / 100 / 2000 |
| Событий потеряно / вторых эффектов | 0 / 0 | 0 / 0 | 0 / 0 |
| `BetAccepted` p50 / p99, мс | 52,3 / 100,9 | 50,7 / 101,0 | 150 / 500 |
| Память сервиса: наклон, МиБ/мин / пик, МиБ | 0,62 / 46,9 | 0,12 / 61,9 | 1 / 200 |
| Горутины, пик | 144 | 145 | 400 |
| Пул запросов / пул фона занят, пик | 30% / 75% | 30% / 50% | 90% |
| Ожидание в PgBouncer на транзакцию, мс: `wallet` / `wallet_worker` / `wallet_load` | 0 / 0 / 0,54 | 0 / 0 / 0,26 | 5 |
| Самое старое событие в outbox, с | 0,104 | 0,102 | 1 |
| Отставание потребителя `player.events`, сообщений / копии линии, с | 1 / 0 | 1 / 0 | 100 / 5 |

Раннер CI, задание `stand` на `c5b2929`, два прогона: оба прошли все бюджеты; наклон памяти сервиса 0,943 и 0,179 МиБ/мин, p99 ставки 10,2 и 6,3 мс.

### Решения этапа

- До реализации: фон на своём алиасе (DEC-100110); ключи, лимит дня и статус в базе (DEC-100111); проекции и отказы, пока нет line-service, player-service и BFF (DEC-100112).
- По ходу: охват `lock_timeout`, игрок без кэша, версии событий, чтение `line.odds`, переменные и срок вызова, повтор `Deposit`, ограничения схемы, спан вызова, проба `wallet_load`, требования выдержки — одна запись DEC-100113.
- Два ADR этапа приняты через хаб: ADR-100012 — горячий путь, ADR-100013 — статус ставки.

### Что этот pull request не доказал

- В выдержке ни один одновременный повтор не получил `ABORTED`: первый запрос успевал за 100 мс. Путь 409 доказывает тест AC-01, а не выдержка.
- `LINE_STALE` в выдержке не встречается: его доказывают тесты модуля (PRA-STAB-SOAK).
- Выдержка мерилась на двух машинах — ноутбуке и раннере CI.
- Линию, игроков и вызовы даёт программа нагрузки, а не line-service, player-service и BFF (DEC-100112).
- Стенд работает с `fsync=off`: доказана стойкость к падению процессов, а не к отключению питания (DEC-100101).

### Известные ограничения и отложенное

- Бюджеты ставок, событий и копии линии — стартовые числа плана; по правилу «худшее × 2–3» их не пересчитывали (PRA-STAB-SOAK).
- Пул фона в первом прогоне на ноутбуке был занят на 75% при бюджете 90%, а наклон памяти в первом прогоне раннера — 0,943 МиБ/мин при бюджете 1. У этих двух бюджетов запас самый малый.
- Алиас `wallet_load` держит прежние 48 клиентов и 28 серверных соединений при пуле программы в 2 (MEC-INFRA).
- Из метрик приёма построена только `bets_total{result}` (MEC-OBSERVABILITY).
- Пополнение блокирует только `cash`; с RM-0009 каждая операция, которая пишет `BalanceChanged`, блокирует оба счёта (MEC-LEDGER).
- Версии `BetSettlementApplied` и `BetVoided` задаёт RM-0009 (MEC-CONTRACTS); tombstone и транзакционная запись в `line.odds` — RM-0006 (MEC-PROJECTIONS).
