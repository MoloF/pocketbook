---
id: RM-0009
rev: 6
class: spec
status: shipped
shipped: "2026-12-12"
title: "Этап 9. Расчёт"
parent: MEC-SETTLEMENT
scope: [betting]
release: proof
priority: must
estimate: 8-10
date: "2026-12-09"
links:
  depends_on: [RM-0008]
---

# Этап 9. Расчёт

## Зачем

Путь ставки завершается выплатой, а перерасчёт и запоздавшие события не ломают ни статус, ни деньги.

## Что входит

- settlement-service: результаты с версиями, задание расчёта в строке версии, проекция принятых ставок и встреча ставки с результатом на строке исхода, расчёт страницами, `BetSettled` через outbox (MEC-SETTLEMENT, DEC-100136, DEC-100140).
- wallet-service: применение `BetSettled` своим пулом на алиасе `wallet_settlement` (DEC-100137) — защёлка `settled_at`, проигрыш или выигрыш, затем перерасчёт на разницу, отсечка устаревшей версии под блокировкой строки ставки (DEC-100089); возврат `VoidBet` — снятие холда до расчёта, седьмая операция ledger `void` после (DEC-100136). Операции расчёта построены на RM-0003 (DEC-100055).
- Повтор на месте, DLQ трёх новых групп и команда возврата из DLQ `bin/dlq`; retry-топиков нет (DEC-100135).
- feed-simulator правит долю результатов второй версией (MEC-LINE); BFF открывает `POST /admin/bets/{id}/void` для `finance` и `admin` (MEC-BFF).

## Не входит

- Ручной расчёт через интерфейс: остаётся только защёлка `manual_settlement_at`, которую пока не ставит ни один код.
- Retry-топики (DEC-100135) и гашение долга `player:debt` (DEC-100066).

## Опирается на

MEC-SETTLEMENT, MEC-BET-STATUS, MEC-LEDGER, MEC-KAFKA, MEC-CONTRACTS, MEC-CONNECTION-LIMITS.

## Решения этапа

ADR-100019: перерасчёт знаковой разницей вместо команд отмены, долг при отрицательной разнице, повтор на месте вместо retry-топика. Записи владельца: DEC-100135 (DLQ и возврат), DEC-100136 (выплата, поздняя ставка, операция `void`), DEC-100137 (пул расчётов и выборка Kafka), DEC-100138 (ставка, выплата которой не помещается), DEC-100139 (пул судится по ожиданию), DEC-100140 (решения реализации).

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Результат рассчитывает все принятые ставки {#AC-01 done=true}

Результат рассчитывает все принятые ставки по исходу батчами.

### Новая версия результата проводит только дельту {#AC-02 done=true}

Новая версия результата проводит только разницу с уже проведённой суммой.

### Порядок и повторы событий не меняют итог {#AC-03 done=true rev=2}

События одной ставки в случайном порядке и с повторами дают тот же статус и те же проводки. Версия результата старше уже применённой денег не двигает: её отсекает модуль ставок под блокировкой строки ставки, ledger порядок версий не сверяет (DEC-100089).

### Необрабатываемое сообщение уходит в DLQ {#AC-04 done=true}

Сообщение, которое невозможно обработать, уходит в DLQ.

### Возврат ставки до и после расчёта {#AC-100001 done=true}

`VoidBet` принятой ставки снимает холд; рассчитанной — проводит операцию `void` до суммы ставки: `cash`, а недостающее — `debt`. Повтор денег не двигает, `BetSettled` после возврата не применяется. Через BFF роли `finance` и `admin` получают 200, игрок — 403. Красит тест: снятие холда после расчёта.

### Возврат сообщения из DLQ {#AC-100002 done=true}

`bin/dlq replay` возвращает сообщение из DLQ в исходный топик с ключом и заголовками; группа, где оно упало, применяет его один раз, другие отбрасывают копию по inbox; для сжимаемого топика — отказ. Красит тест: возврат без ключа.

## Реализация

Этап слит в `main` pull request [#18](https://github.com/MoloF/pocketbook/pull/18), 2026-12-12, способом rebase: тринадцать коммитов ветки `stage-09-settlement` стали коммитами `8e9d120`…`5132e89`. Ревью принято на третьем круге. Выдержка CI на #18 — [прогон 48912176380](https://github.com/MoloF/pocketbook/actions/runs/48912176380), 107 проверок из 107; [прогон 48914328183](https://github.com/MoloF/pocketbook/actions/runs/48914328183) — #18 после первого подъёма бюджета задержки; [прогон 48915634225](https://github.com/MoloF/pocketbook/actions/runs/48915634225) — `main` после #18. Все три PASS. За ним пришло исправление отдельным pull request — отступление от PRA-ENG-ONE-STAGE-ONE-PR, которое здесь видно:

- [#19](https://github.com/MoloF/pocketbook/pull/19), 2026-12-12, коммит `7319d2e`, ветка `stage-09-latency-budget`: бюджеты задержки расчёта p50 750 и p99 8000 мс по выдержкам раннера CI (PRA-ENG-SOAK-BUDGETS, PR-100300). Проверка CI — [прогон 48917586271](https://github.com/MoloF/pocketbook/actions/runs/48917586271), PASS, p99 расчёта 2215 мс.

Проверка CI на `main` после #19, на `7319d2e`: [прогон 48918946469](https://github.com/MoloF/pocketbook/actions/runs/48918946469), зелёный, выдержка PASS, 107 проверок из 107: 7497 ставок рассчитано, 456 из них — правкой, задержка расчёта p50 / p95 / p99 / худшая — 213 / 1799 / 2257 / 2370 мс.

### Что построено

| Что | Где |
| --- | --- |
| settlement-service: результаты с версиями и задание в строке версии, проекция ставок, встреча на строке исхода, расчёт страницами, outbox, сторож `settlement-batch`, конфигурация с проверкой пула | `cmd/settlement`, `internal/settlement` |
| Применение расчёта и возврат: колонки `outcome`, `result_version`, `payout`, `version`, `manual_settlement_at` с `CHECK`; потребитель `wallet-settlement` на своём пуле, 3 обработчика на 4 соединения; метрики ожидания захвата пулов | `internal/wallet/betting`, `internal/wallet/app`, `internal/wallet/migrations` |
| Ledger: операция `void`, оба счёта баланса в каждой операции, `BalanceMoved` | `internal/wallet/ledger` |
| `money.MulTrunc` | `pkg/money` |
| Выборка потребителя 256 КиБ, заголовки `dlq-group`, `dlq-partition`, `dlq-offset`, чтение и возврат DLQ; команда `bin/dlq` | `pkg/kafkax`, `cmd/dlq` |
| Маршрут возврата ставки, группа realm `/finances` | `internal/bff`, `deploy/compose/keycloak` |
| Правки результатов в фиде | `internal/feedsim` |
| Стенд: роль, схема и алиас `settlement`, алиас `wallet_settlement`, два DLQ-топика, Prometheus, проверки `pkg/standtest` и задания `stand`, семь историй goose | `deploy/compose`, `pkg/standtest`, `.github/workflows/ci.yml`, `Makefile`, `.env.example` |
| Границы `settlement-own-internal-only` и `settlement-no-redis-grpc` с фикстурой; 23 отказа фикстур | `.golangci.yml`, `testdata/boundaries/internal/settlement`, `Makefile` |
| Тест отказа «settlement-service лежит» | `e2e/settlement_test.go` |
| Выдержка: settlement-service, правки, возвраты через BFF, проверка расчёта и денег в конце, ожидание захвата пула фона; одиннадцать бюджетов расчёта и `worker_pool_acquire_wait_s` | `load/soak`, `load/healthz.budgets.json` |
| Разделы Settlement, `bin/dlq`, сценарий «settlement-service лежит», числа выдержки | `README.md` |

### Чем проверены критерии

| Критерий | Тесты |
| --- | --- |
| AC-01 | `TestApply_settlesEveryBet`, `TestRunJob_carriesOnAfterCut`, `TestPage_failureKeepsCursor`, `TestAccepted_lateBet`, `TestAccepted_resultWaitsForBet`, `TestAccepted_waitsForResult` в `internal/settlement/app`; `TestApply_settlesEveryBet`, `TestRunJob_carriesOnAfterCut` и `TestAccepted_lateBet` сверяют и счётчик `settlement_bets_settled_total`; `TestServe_settlesFromKafka` в `internal/settlement`; `TestBetsAreSettledAcrossAKilledSettlementService` в `e2e` |
| AC-02 | `TestResettle_difference`: ставка 10 по 2.5 — выигрыш 25, проигрыш −25 с уходом в `debt`, снова +25; `TestApply_versions` в `internal/settlement/app`; `TestWin_settlementsMoveMoney` в ledger; `TestOpenBackground_settlements` |
| AC-03 | `TestSettler_anyOrder`: шесть порядков трёх версий, каждая от одного до трёх раз; `TestLockSettledBet_waits`; `TestSkipReason`; `TestApply_olderVersionAfterNewer` в `internal/settlement/app` |
| AC-04 | `TestApply_invalid` и `TestBets_invalid` в `internal/settlement/app`; `TestServe_betEvents` в `internal/settlement`: негодный `BetAccepted` уходит в `bet.events.dlq` с причиной и группой, а другие ставки рынка рассчитываются; `TestServe_temporaryFailureRetried` там же; `TestErrInvalidSettlement`, `TestLedgerError`, `TestOpenBackground_settlementRetried` в wallet-service |
| AC-100001 | `TestVoidBet`, `TestVoidBet_notFound` в `internal/wallet/app`; `TestStaffVoidsABetOfItsBrand` в BFF; `TestServe_betEvents` в `internal/settlement`: ставку, возвращённую до результата, задание не рассчитывает; в выдержке — возвраты до и после расчёта |
| AC-100002 | `TestReplayIsAppliedOnceByTheGroupThatFailed` в `cmd/dlq`; `TestReplaySendsTheMessageBackAsItCame`, `TestReplayRefuses`, `TestListDeadLetters` в `pkg/kafkax` |

Сверх критериев: `TestMulTrunc`, `TestPayout` в `internal/settlement/settle`; `TestApply_payoutOverflow`, `TestPage_leftOutCountedOnce`, `TestNewLeftOutCounter` в `internal/settlement/app` (DEC-100138); `TestBalance_versionPerChange`, `TestLockAccounts_behindUncommitted`, `TestInsertOperation_wrongRows`, `TestSettle_resultWithLatch`, `TestSettle_operationByPayout`; `TestPage_hangIsStall`; `TestValidate` в `internal/settlement`; `TestSettlementHandlers`; `TestCollectors_waits` в `pkg/pgpool`; `TestConsumerReadsAMessageLargerThanItsFetch`; лимиты и порчи `pkg/standtest`.

### Числа выдержки

Приёмка — две выдержки подряд на окончательном дереве на ноутбуке, `soak-20261212T005724Z` и `soak-20261212T010320Z`, и smoke `smoke-20261212T010913Z` после них: все PASS, 85 бюджетов из 85 и 23 из 23. Выдержки CI: 48912176380 (#18), 48914328183 (#18), 48915634225 (`main` после #18), 48917586271 (#19) и 48918946469 (`main` после #19), все PASS, 107 проверок из 107; в таблице — первая, прочерк — число, которого из прогона CI не брали. Задержку расчёта ставят прогоны CI (PRA-ENG-SOAK-BUDGETS): p50 / p99 — 210 / 2005, p99 1909 и 251 / 2817 мс при худшем 3242. Отчёты приложены к задаче T-0014; в git каталога `load/reports` нет.

| Мера расчёта | Прогон 1 | Прогон 2 | CI 48912176380 | Бюджет |
| --- | --- | --- | --- | --- |
| Версий результатов прочитано; правок | 933; 38 | 936; 41 | — | |
| Ставок рассчитано по последней версии; перерасчитано правкой | 6879; 352 | 7448; 306 | 7154; 317 | |
| Возвращено до и после расчёта | 70, 70 | 76, 75 | 73, 72 | каждое хоть раз |
| Без расчёта в конце; расхождения денег; устаревшие применённые | 0; 0; 0 | 0; 0; 0 | 0; 0; 0 | 0; 0; 0 |
| Задержка расчёта p50 / p99 / худшая, мс | 174 / 1522 / 1627 | 178 / 1465 / 1976 | 210 / 2005 / 2122 | 750 / 8000 |
| settlement-service: пик памяти, МиБ, и наклон, МиБ/мин; пик горутин | 41,3, 0,64; 134 | 40,1, 0,17; 134 | 37,5, 0,54; 134 | 100, 1; 300 |
| Возраст outbox settlement-service, с | 0,097 | 0,067 | — | 1 |
| Отставание `settlement-results`, `settlement-bets`, `wallet-settlement` | 0, 3, 25 | 0, 4, 51 | 0, 3, 19 | 150 каждой |
| Пулы, пик: settlement-service / расчёты wallet-service | 40% / 75% | 30% / 75% | — | 90% |
| Пул фона wallet-service: захваты с ожиданием, время ожидания | 0, 0 с | 0, 0 с | 0, 0 с | 1 с |
| PgBouncer, худшее ожидание `settlement` и `wallet_settlement`, мс | 0, 0 | 0, 0 | — | 100 |
| DLQ трёх новых групп; срабатывания сторожей | 0; 0 | 0; 0 | — | 0; 0 |

### Что нашлось по ходу

- Записи анализа: DLQ и возврат без retry-топиков (PR-100274, DEC-100135), выплата, поздняя ставка и операция `void` (PR-100275, DEC-100136), пул расчётов и выборка 256 КиБ (PR-100276, DEC-100137). Решения реализации — PR-100278, DEC-100140: задание в строке результата без таблицы `jobs`, 3 обработчика на пул 4, p99 расчёта 3200 мс вместо 2000 плана.
- Ревью: одна ставка, выплата которой не помещается в 18 знаков, делала негодным весь результат рынка; теперь пропускается только она, со счётчиком и строкой warn (PR-100279, DEC-100138). Счётчик назван `settlement_bets_left_out_total`, а не `settlement_skipped_total` записи: это имя уже у wallet-service.
- Выдержка: бюджет `pool_in_use_share` пула фона wallet-service покрасил прогон без голодания, 4 из 4 в одном замере. Карточка C-0011 решена через DEC-100139 (PR-100280): пул фона судится ожиданием захвата, `worker_pool_acquire_wait_s`; доля остаётся в отчёте.
- C-0008 закрыта этапом: выборка всех потребителей `pkg/kafkax` — 256 КиБ (DEC-100137).
- C-0013 (ложный 409 `IN_PROGRESS` из `pkg/idem`) в выдержках этапа, на ноутбуке и на CI, не проявилась; карточка остаётся открытой.
- Задержка расчёта на раннере CI выше, чем на ноутбуке: p99 2005, 1909 и 2817 мс против 1588. Бюджет 3200 мс, а затем 5000 оказывались ниже удвоенного худшего; по трём прогонам CI он стал 8000, p50 — 750 (#19, PR-100300). После этого p99 было 2215 мс в прогоне #19 и 2257 мс на `main`.
- Канон: таблица лимитов соединений вынесена из MEC-INFRA в MEC-CONNECTION-LIMITS — файл стендов упёрся в предел 32 КиБ.

### Что этот pull request не доказал

- Ставка, выплата которой не помещается, сегодня невозможна: `WALLET_STAKE_MAX` 1000 × `FEED_RAW_ODDS_MAX` 8 = 8000. Путь доказан тестами с подставленной ставкой, на стенде его не было.
- Ручного расчёта нет: пропуск по `manual_settlement_at` доказан тестом, защёлку ставит только тест.
- Экземпляр settlement-service в выдержке один; ребаланс между экземплярами под нагрузкой не проверен.
- `worker_pool_acquire_wait_s` — пол в 1 с, а не худшее × 2–3: каждый прогон, CI тоже, намерил 0 с, и голодания пула фона выдержка не видела ни разу (DEC-100139).
- Игроков по-прежнему публикует программа нагрузки (DEC-100112); стенд работает с `fsync=off` (DEC-100101).

### Известные ограничения и отложенное

- Долг не виден в балансе: перерасчёт, целиком ушедший в `debt`, `BalanceChanged` не пишет; гашения долга нет (ADR-100019).
- `feed.results.dlq` общий у line-service и settlement-service: `bin/dlq replay` отдаёт копию обеим группам, обе её отбрасывают или применяют один раз.
- Порядок версий одной ставки держит отсечка под блокировкой строки ставки, а не outbox (DEC-100089).
- Строки inbox не удаляются (`pkg/inbox`): таблицы растут с каждым событием.
- Наклон памяти settlement-service на раннере CI — 0,54, 0,69 и 0,21 МиБ/мин при бюджете 1: запас вдвое и меньше; тот же вопрос для wallet-service — карточка C-0010.
- `spec check` красный по размеру `docs/index.md`, как и до этапа (C-0007).
