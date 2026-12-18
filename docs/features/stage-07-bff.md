---
id: RM-0007
rev: 5
class: spec
status: shipped
shipped: "2026-12-11"
title: "Этап 7. BFF"
parent: MEC-BFF
scope: [edge]
release: bet-path
priority: must
estimate: 8-10
date: "2026-12-09"
links:
  depends_on: [RM-0006]
---

# Этап 7. BFF

## Зачем

После этого этапа ставка проходит путь от REST-запроса до проводки в ledger: первый релиз плана закрыт.

## Что входит

- BFF — единственный вход (MEC-BFF): REST этапа — каталог, ставка, история и статус ставки, баланс, тестовое пополнение, билет realtime. Вызовы wallet-service идут по gRPC со своим сроком и `traceparent`, ответы кошелька переводятся в коды REST по таблице.
- Проверка JWT Keycloak по ключам JWKS в памяти через go-oidc. Ключи обновляет свой цикл раз в 5 минут, без ключей BFF не стартует. Игрок — `sub`, бренд — организация Keycloak. Права — по таблице «роль → разрешённые операции», порядок отказов — 503, 401, 403, 429.
- Лимит запросов — окно в секунду в общем Redis; если Redis не отвечает, лимит открыт. Каталог BFF только читает. У BFF свой пользователь ACL `bff` и пул 8, пайплайны каждого клиента Redis идут через его основной пул (MEC-INFRA).
- Явные пределы на каждом слое: одновременные запросы, сроки HTTP-сервера и запроса, размеры заголовков и тела, срок вызова кошелька; у сервера gRPC кошелька — `WALLET_GRPC_MAX_CONCURRENT_STREAMS` (MEC-CONTRACTS, MEC-SCALING).
- Билет realtime-service — `pkg/ticket`: `v1.<payload>.<HMAC-SHA256>`, 30 секунд (MEC-REALTIME).
- Realm стенда: клиенты `pocketbook-bff`, `pocketbook-dev` и `pocketbook-load`, роли, бренды `brand-a` и `brand-b`, по пользователю каждой роли; пароли и секрет — плейсхолдеры.
- Один трейс от REST до ledger: свой трейс на входе BFF, спан каждой операции ledger (MEC-OBSERVABILITY).
- Выдержка через BFF: пользователи прогона в Keycloak, пробы 401, 403 и 429, 58 бюджетов (PRA-STAB-SOAK).
- Перенесено с прошлых этапов: предел потоков gRPC кошелька (RM-0005) и нестабильный `TestFeedHoldsItsRate` (карточка C-0009).

## Не входит

Kafka в BFF, бизнес-правила и кэш баланса: их в BFF нет никогда (RULE-BFF-NO-KAFKA); PostgreSQL в BFF тоже нет. Маршруты профиля, лимитов и KYC приходят на RM-0010, возврат ставки — на RM-0009. Realm и BFF в kind через Terraform — RM-0011. Отзыва токена до его срока нет (ADR-100016).

## Опирается на

MEC-BFF, MEC-CONTRACTS, MEC-ARCH-RULES, MEC-REALTIME, MEC-INFRA, MEC-OBSERVABILITY, MEC-SCALING, PRA-STAB-SOAK, PRA-ENG-BOUNDARIES.

## Решения этапа

ADR этапа (PRA-ENG-DOCS): ADR-100016 — BFF: REST на входе, gRPC в кошелёк, токены Keycloak проверяются по ключам в памяти, свой трейс на входе, лимит запросов и каталог в общем Redis; Keycloak как провайдер входа. ADR приходит через хаб, а не в pull request: первая его версия, PR-100234, ошибается о старте без ключей и отклоняется, исправленная подаётся под тем же номером. Маршрут и право `SetLimits` — `PUT /me/limits` для игрока, на RM-0010 (DEC-100048).

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Отказы доступа различаются {#AC-01 done=true}

Запрос без токена получает 401, без права 403, сверх лимита 429.

### Один трейс от REST до ledger {#AC-02 done=true}

`POST /bets` проходит до ledger одним трейсом.

### Билет подписан и живёт 30 секунд {#AC-03 done=true}

Билет realtime подписан; через 30 секунд он не принимается.

### В BFF нет клиента Kafka {#AC-04 done=true}

Линтер импортов подтверждает, что в BFF нет клиента Kafka.

## Реализация

Этап слит в `main` одним pull request: [#12](https://github.com/MoloF/pocketbook/pull/12), 2026-12-11, способом rebase. Одиннадцать коммитов ветки `d343fa6`…`2a51449` стали коммитами `25c859e`…`656b21b`. Проверка pull request в CI зелёная, выдержка CI на нём прошла: [прогон 48756125728](https://github.com/MoloF/pocketbook/actions/runs/48756125728). Прогон CI на `main` после слияния шёл, когда этот раздел писался. Ревью принято на третьем круге.

### Что построено

| Что | Где |
| --- | --- |
| BFF: конфигурация с проверкой пределов и сроков на старте, ключи JWKS и их цикл, проверка токена, таблица прав, лимит запросов, чтение каталога, клиент кошелька со сроком и `traceparent`, коды REST, билет, свой трейс на входе, сторожа запроса и цикла ключей, метрики | `cmd/bff`, `internal/bff` |
| Билет: подпись и проверка с часами извне | `pkg/ticket` |
| Сервер gRPC кошелька с пределом потоков на соединение | `internal/wallet/app` |
| Спан каждой операции ledger | `internal/wallet/ledger` |
| Имена кодов gRPC и признак сбоя сервера; телеметрия для тестов в одном процессе | `pkg/obs` |
| Пайплайны Redis в пуле line-service | `internal/line` |
| Частота фида судится итогом и пределом в секунду (C-0009) | `internal/feedsim` |
| Тест одного трейса BFF → кошелёк → ledger | `e2e` |
| Стенд: пользователь Redis `bff`, realm Keycloak с импортом и плейсхолдерами, BFF в Prometheus, переменные `BFF_*`, `REALTIME_TICKET_KEY`, `KEYCLOAK_*` | `deploy/compose`, `.env.example`, `Makefile` |
| Проверки стенда: права `bff`, сумма пулов, секреты realm | `pkg/standtest` |
| Выдержка через BFF: пользователи Keycloak, k6 со входом, пробы доступа, бюджеты BFF | `load/soak`, `load/healthz.js`, `load/healthz.budgets.json` |
| CI: пятеро пользователей Redis, токен игрока `brand-a` из realm, лог BFF рядом с отчётом | `.github/workflows/ci.yml` |
| Границы `bff-no-kafka`, `bff-no-postgres` и `internal-in-services-and-e2e-tests-only` с фикстурами и счётом отказов | `.golangci.yml`, `testdata/boundaries`, `Makefile` |
| Разделы о BFF, Keycloak и числах выдержки | `README.md` |

### Чем проверены критерии

| Критерий | Тесты |
| --- | --- |
| AC-01 | `TestGuard_refusals` в `internal/bff/httpapi`: нет токена, чужая подпись, просроченный, чужая аудитория, неизвестный ключ — 401 без обращения к JWKS; роль без права — 403; 21-й запрос игрока за секунду — 429. `TestGuard_order`, `TestGuard_rights`, `TestGuard_brandOfToken` там же; `TestIdentify` и `TestMay` в `internal/bff/access` — правила токена и прав в домене; в выдержке — `TestBetsOutcome_accessAnswers` в `load/soak/measure` |
| AC-02 | `TestPlaceBet_traceToLedger` в `e2e`: серверный спан BFF, клиентский спан вызова, серверный спан кошелька и спан холда ledger — один `trace_id`, цепочка родителей не рвётся; `TestStartSpan_childOfCaller` в ledger, `TestServe_callerTrace` в кошельке, `TestNewTrace` в `internal/bff/httpapi` |
| AC-03 | `TestVerify` в `pkg/ticket`: через 29,999 с билет принят, через 30 с — нет; изменённый payload, чужой ключ, обрезанная подпись — отказ. `TestSigner_shortKeyOrNoBrand` — короткий ключ и билет без бренда отвергнуты; `TestClaims_guest` — билет без игрока принадлежит гостю бренда (DEC-100172); `TestIssueTicket_brandOfToken` и `TestIssueTicket` в `internal/bff/httpapi` |
| AC-04 | `make lint`: фикстура `testdata/boundaries/internal/bff/kafka` импортирует franz-go и `pkg/kafkax`, правило `bff-no-kafka` отвергает оба; шаг считает отказы всех фикстур, 12 |

Сверх критериев:

- REST: `TestPlaceBet`, `TestWriteCallError_statusText`, `TestReadBody`, `TestLimitInFlight`, `TestGuard_answerWithinWriteTimeout`, `TestGetBalance_walletDeadline`, `TestHandler_noTokenInLogs`, `TestRefusalOf` — одна таблица отказов gRPC для кошелька и player-service — в `internal/bff/httpapi`.
- Ключи: `TestServe_keysFirst` в `internal/bff`; `TestAuthenticate_keysReadAgain`, `TestAuthenticate_signingKeyOnly`, `TestAuthenticate_rotatedKey` в `internal/bff/httpapi`; `TestKeys_noneRead` в `internal/bff/realm`.
- Redis: `TestListEvents`, `TestHandler_redisAway`, `TestGuard_limitPerPlayer` в `internal/bff/httpapi`; `TestNew_starvedPoolCounted` в `internal/bff/redisclient`; `TestAllow_clientLeft` в `internal/bff/ratelimit`; `TestWrite_insidePool` в `internal/line/catalog`.
- Конфигурация: `TestConfigFromEnv` и `TestConfigFromEnv_envExample` в `cmd/bff`.
- Кошелёк: `TestNewGRPCServer_streamLimit` — предел 2, третий вызов не доходит до обработчика, пока не отпущен один; нулевой предел отвергает `TestValidate`.
- Фид: `TestPublisher_holdsRate` в `internal/feedsim` судит предел в секунду и итог ±2% (C-0009).
- Стенд: `TestStand_realmHoldsNoSecret`, `TestRedisConfig_limits` с порчами для `bff`, `TestStartRedis_userRights` в `pkg/standtest`.
- Выдержка: `TestRestWallet_placeBet`, `TestProbes_tick` в `load/soak/load`; `TestParseBFFMetrics` в `load/soak/measure`.

### Числа выдержки

Профиль soak: 100 запросов/с к каталогу через BFF, 50 ставок/с `POST /bets`, 20 чтений/с, 100 обновлений фида/с, 1 состояние игрока/с, 5 минут. Приёмка — два прогона тестера подряд на окончательном дереве, на ноутбуке (darwin/arm64, 14 ядер): `soak-20261211T092332Z` и `soak-20261211T092926Z`. Оба PASS, 68 проверок из 68. Выдержка CI на pull request тоже PASS. Отчёты приложены к задаче T-0012; в git каталога `load/reports` нет.

| Мера | Прогон 1 | Прогон 2 | CI | Бюджет |
| --- | --- | --- | --- | --- |
| Каталог через BFF p50 / p99 / худшая, мс | 1,71 / 4,92 / 57,1 | 1,76 / 4,89 / 26,3 | 2,1 / 8,5 / — | 5 / 50 / 1000 |
| Запросы: доля частоты; ошибки | 100%; 0 | 100%; 0 | — | не меньше 95%; 0 |
| `POST /bets` p50 / p95 / p99 / худшая, мс | 6,02 / 12,8 / 15,3 / 61,6 | 6,35 / 12,3 / 14,7 / 89,4 | 7,4 / — / 19,7 / — | 20 / 50 / 100 / 2000 |
| Ставки, доля частоты | 99,99% | 99,95% | — | не меньше 95% |
| Принято / `INSUFFICIENT_FUNDS` / `LIMIT_EXCEEDED` / `MARKET_SUSPENDED` / `ODDS_CHANGED` / `PLAYER_BLOCKED` | 7175 / 208 / 1649 / 2592 / 452 / 2922 | 7866 / 233 / 1378 / 2665 / 507 / 2344 | — | каждый ответ хоть раз |
| 401 / 403 / 429 шумному игроку; 429 другим | 299 / 299 / 540; 0 | 300 / 300 / 540; 0 | —; 0 | каждый хоть раз; 0 |
| Ошибки ставок, нарушения идемпотентности, событий потеряно, вторых эффектов | 0, 0, 0, 0 | 0, 0, 0, 0 | — | 0 |
| `BetAccepted` p50 / p99, мс | 51,8 / 100,3 | 51,3 / 100,4 | — | 150 / 500 |
| BFF: память наклон, МиБ/мин / пик, МиБ; горутины пик | 0,47 / 43,8; 83 | 0,60 / 43,6; 83 | 0,32 / 37,2; 83 | 1 / 150; 300 |
| Пул Redis BFF, пик; пропущено лимитом без счёта: Redis, пул | 50%; 0, 0 | 50%; 0, 0 | 50%; 0, 0 | 90%; 0, 0 |
| wallet-service: память наклон / пик; горутины пик | 0,55 / 42,8; 100 | 0,30 / 42,1; 98 | — | 1 / 200; 400 |
| Задержка линии p50 / p99, мс; обновлений потеряно | 1 / 3; 0 | 1 / 2; 0 | — | 3 / 9; 0 |
| Возраст каталога, с; расхождений | 0,46; 0 | 0,98; 0 | — | 3; 0 |

### Что нашлось по ходу

- Keycloak 26.8: без своих областей клиента в токене нет `sub` и ролей, а admin API требует области `kc-admin-api`; realm задаёт их сам. Id организации в токене есть, запасной отображатель не понадобился (PR-100239).
- Замечания первого круга ревью и тестера (PR-100240): текст статуса gRPC уходил клиенту — теперь постоянное сообщение по коду; запрос получил срок `BFF_WRITE_TIMEOUT` − 500 мс, чтобы 504 доходил до клиента; входящий `traceparent` клиента отбрасывается; открытый лимит получил два нулевых бюджета выдержки.
- Замечания второго круга (PR-100245): go-redis держит для пайплайнов второй пул, до 10 соединений вне `MaxActiveConns`, и реальный потолок BFF был 8 + 10, line-service — 4 + 10. Исправлено у обоих и в `pkg/standtest`. Ожидание пула стало половиной срока, чтобы его таймаут считался; старт проверяет `BFF_READ_TIMEOUT`; текст ответов 4xx не пишется в лог; запрос, брошенный клиентом, — не отказ Redis.
- Выдержка: в одном из прогонов круга 1 шумный игрок слал 30 запросов разом и занимал все восемь соединений Redis BFF; теперь он шлёт по 4. Пик памяти BFF в плане был 100 МиБ, меньше удвоенного худшего, 54,6 МиБ, и стал 150 (DEC-100104).
- Канон: MEC-SCALING называл 429 и для предела одновременных запросов — теперь 503. MEC-INFRA и PRA-ENG-STABILITY упёрлись в предел 32 КиБ: realm описан в MEC-BFF, два абзаца-журнала выдержки сжаты со ссылкой на README.

### Что этот pull request не доказал

- Выдержка мерилась на двух машинах — ноутбуке и раннере CI.
- Игроков по-прежнему публикует программа нагрузки, а не player-service (DEC-100112).
- В приёмочных прогонах ни один одновременный повтор ставки снова не получил `ABORTED`: путь 409 доказывают тесты RM-0005 и таблица кодов BFF.
- Смена ключа realm проверена тестом с подменным JWKS, а не на живом Keycloak.
- Токен действует до своего срока, отзыва нет (ADR-100016).
- Стенд работает с `fsync=off`: доказана стойкость к падению процессов, а не к отключению питания (DEC-100101).
- Realm и BFF есть только на стенде docker-compose; в kind они придут на RM-0011.

### Известные ограничения и отложенное

- ADR-100016 ещё не в `main`: он приходит через хаб после того, как владелец отклонит PR-100234 и подтвердит исправленный.
- Записи PR-100231, PR-100232, PR-100233, PR-100239, PR-100240 и PR-100245 ждут ответа владельца; канон этапа написан по их рабочим ответам.
- Общий Redis: каталог и счётчики BFF делят одну память и один предел соединений, риск принят (DEC-100116).
- MEC-INFRA — 32,7 КиБ при пределе 32 КиБ: следующее дополнение стенда потребует разделить документ.
- `spec check` красный по размеру `docs/index.md` (26 421 байт при 18 432), как и до этапа.
- В MEC-IDEMPOTENCY и MEC-LEDGER остались устаревшие ссылки на PR-100196.
