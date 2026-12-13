---
id: RM-0010
rev: 2
class: spec
status: shipped
shipped: "2026-12-13"
title: "Этап 10. Игрок и PII"
parent: MEC-PII
scope: [player]
release: proof
priority: must
estimate: 6-8
date: "2026-12-09"
links:
  depends_on: [RM-0009]
---

# Этап 10. Игрок и PII

## Зачем

Персональные данные живут в одном сервисе и только зашифрованными; удаление игрока не трогает финансовую историю.

## Что входит

- player-service: регистрация — `Register`, связь с пользователем Keycloak `RecordLogin` (таблица `player_logins`), затем `FinishRegistration`, когда BFF завёл логин, — вход по почте `FindPlayer`, профиль, лимиты, заглушка KYC, `Erase` с надгробием; `PlayerUpdated` без персональных данных через outbox (MEC-PII, MEC-CONTRACTS, DEC-100142, DEC-100148).
- `pkg/pii`: ключи из двух секретов окружения через HKDF, ключ данных на игрока, шифрование полей AES-256-GCM, слепой индекс почты, тип `pii.String` и маска атрибутов логов; логгер `pkg/obs` всех сервисов маскирует их (DEC-100141, DEC-100144).
- Журнал доступа в транзакции чтения; `Erase` уничтожает ключ данных и индекс.
- BFF: `POST /signup`, `POST /signin`, `POST /token/refresh` без токена и с защитой только в BFF, `/me` для игрока; Keycloak без персональных данных — логин игрока равен `player_id`, UUID v7 (MEC-BFF, DEC-100145, DEC-100146, DEC-100147, DEC-100148).
- Collector: процессор `attributes/pii` и конвейер `traces/canary` с экспортом в файл (MEC-OBSERVABILITY).
- Тест-канарейка — последняя фаза `make load` в smoke и soak, в CI тоже; выдержка гонит игроков через BFF, программа в `player.events` не пишет (PRA-STAB-SOAK, DEC-100143).

## Не входит

- Реальный KYC; сроки хранения полей и фоновая очистка — «Открыто» в MEC-PII (DEC-100142).
- Хранилище ключей: Vault в продовом режиме и ключи данных в Vault Transit — карточка «Идеи вне рамок»; без них удаление не доходит до бэкапов и старых версий строк (MEC-PII, «Удаление и его предел»).
- Блокировка игрока (`BLOCKED`) и сброс пароля по почте.
- Правило UUID v7 в MEC-ARCH-RULES и перевод `pkg/outbox` и тестов на v7 — отдельная задача после этапа (DEC-100146).

## Опирается на

MEC-PII, MEC-OBSERVABILITY, MEC-PROJECTIONS, MEC-BFF, MEC-CONTRACTS, MEC-CONNECTION-LIMITS.

## Решения этапа

ADR-100020: шифрование в приложении, ключ данных на игрока, удаление уничтожением ключа, слепой индекс почты, предел удаления. Записи владельца: DEC-100141 (ключ из окружения и оговорка про бэкапы), DEC-100142 (удаление, журнал, сроки хранения), DEC-100143 (канарейка и выдержка), DEC-100144 (решения реализации), DEC-100145 (Keycloak без персональных данных), DEC-100146 (UUID v7), DEC-100147 (вход и регистрация через BFF, FindPlayer), DEC-100148 (регистрация сначала в базе, пара токенов, защита в BFF, мера памяти), DEC-100149 (пустой `player_id` в `FindPlayerRequest`), DEC-100150 (незавершённая регистрация, FinishRegistration, защита; PR-100311), DEC-100151 (логин не удаляется, вход персонала, без ротации токенов), DEC-100152 (наклон горутин по минимумам окон). Связь игрока с пользователем Keycloak — открытая запись PR-100324; канон раунда 5 — открытые правки PR-100325…PR-100330.

## Критерии готовности

Этап закрывается одним pull request (PRA-ENG-ONE-STAGE-ONE-PR). Критерий проверяется автоматическим тестом, если не помечен как ручная проверка.

### Поля зашифрованы в базе {#AC-01 done=true}

Персональные поля лежат в базе зашифрованными.

### Поиск по email идёт через слепой индекс {#AC-02 done=true}

Игрок находится по email без расшифровки полей.

### После `Erase` данные не читаются {#AC-03 done=true}

После `Erase` персональные данные игрока не читаются.

### Канарейка не находит маркеров {#AC-04 done=true rev=2}

Маркерное значение не встречается в логах, трейсах и событиях, а с DEC-100143 и DEC-100145 — и в таблицах всех схем, и в базе и логе Keycloak.

### Персональное значение в логе — маска {#AC-100001 done=true}

`pii.String` печатает `***` в `slog`, в `fmt` любым глаголом и в JSON. Атрибуты `email`, `user.email`, `Full_Name` и группа с таким именем, `WithGroup` тоже, пишутся маской. Список процессора `attributes/pii` Collector равен `pii.SensitiveKeys`. Красят тест: снятый `ReplaceAttr`; `LogValue`, который отдаёт значение; ключ, убранный из Collector.

### Каждое чтение персональных данных — в журнале {#AC-100002 done=true}

`GetProfile` пишет одну строку журнала — чьи данные, кто, роль, цель, `trace_id` — в транзакции чтения; вставка не удалась — профиля нет. Красит тест: журнал после фиксации чтения.

### Удаление игрока не трогает финансовую историю {#AC-100003 done=true}

Игрок регистрируется через BFF, его ставка принята и рассчитана; после `DELETE /me` пользователя в Keycloak нет, новая ставка получает `PLAYER_BLOCKED`, а ставки, проводки и надгробие в проекции кошелька целы. Отказ Keycloak — 503, повтор — 204; сотруднику `/me` — 403. Красят тест: `Erase` без события `deleted`; удаление в Keycloak раньше `Erase` при сбое `Erase`.

## Реализация

Этап слит в `main` pull request [#20](https://github.com/MoloF/pocketbook/pull/20), 2026-12-13, способом rebase: двадцать коммитов ветки `stage-10-player-pii` стали коммитами `d6c7692`…`ba17123` поверх `85b4d77`. Ревью шло пять кругов. Прогоны CI на #20:

| Прогон | Итог |
| --- | --- |
| [49026633488](https://github.com/MoloF/pocketbook/actions/runs/49026633488) | Красный: наклон горутин BFF 1,091 — соединения программы нагрузки |
| [49044022416](https://github.com/MoloF/pocketbook/actions/runs/49044022416) | PASS, 127 из 127 |
| [49045721503](https://github.com/MoloF/pocketbook/actions/runs/49045721503) | Красный: 503 `DELETE /me` от медленного поиска в Keycloak и наклон горутин BFF 1,043 по прежней мере |
| [49063921619](https://github.com/MoloF/pocketbook/actions/runs/49063921619) | PASS, 127 из 127 |

Проверка CI на `main` после #20, на `ba17123`: [прогон 49065044939](https://github.com/MoloF/pocketbook/actions/runs/49065044939), зелёный, выдержка PASS.

### Что построено

| Что | Где |
| --- | --- |
| player-service: конфигурация с проверкой пула и ключей, gRPC с очередью вызовов к базе, outbox и его relay, сторож, остановка 10 с | `cmd/player`, `internal/player` |
| Таблицы `players`, `player_keys`, `player_index`, `access_audit`, `player_logins` с `CHECK` длин и байта версии; outbox пакета | `internal/player/migrations` |
| Ключи, шифрование, слепой индекс, `pii.String`, `SensitiveKeys`, `ReplaceAttr` | `pkg/pii` |
| Маска в логгере всех сервисов, `obs.NewLogger`; `/metrics` без сжатия | `pkg/obs` |
| `FindPlayer`, `FinishRegistration`, `RecordLogin`, `Login` в ответах `Register` и `Erase`, `idempotency_key`, пустой `player_id` у `FindPlayerRequest` | `proto/pocketbook/player/v1`, `proto/contracts_test.go` |
| BFF: `/signup`, `/signin`, `/token/refresh`, `/me`; логин по записанной связи, без поиска; свой предел и лимит адреса у открытых маршрутов, блокировка входа, `bff_requests_in_flight`; клиенты realm `pocketbook-bff-admin` и `pocketbook-bff-signin` | `internal/bff` |
| Realm: профиль без имён, `sub` — логин, игроки стенда — логины v7, клиенты BFF, FGAP v2 на `/players`, сроки токенов из `.env`, отказ игроку в `pocketbook-dev` | `deploy/compose/keycloak` |
| Collector: `attributes/pii`, `traces/canary`, пользователь `make` | `deploy/compose/otel-collector.yaml`, `compose.yaml`, `Makefile` |
| Стенд: роль, схема и алиас `player`, Prometheus, проверки `pkg/standtest` и задания `stand`, девять историй goose | `deploy/compose`, `pkg/standtest`, `.github/workflows/ci.yml`, `Makefile`, `.env.example` |
| Границы `player-own-internal-only` и `player-no-redis` с фикстурой, клиент player-service только в BFF (`forbidigo`); 25 отказов фикстур | `.golangci.yml`, `testdata`, `Makefile` |
| Тесты отказа: регистрация, ставка, удаление через BFF; player-service лежит; оборванная регистрация | `e2e/player_test.go` |
| Выдержка: регистрация и вход через BFF, лимиты, профиль, стирающие, судьба событий игрока, проекция в конце, footprint на macOS и наклон кучи, канарейка, повторы после 503, наклон горутин по минимумам окон; двадцать новых бюджетов | `load/soak`, `load/healthz.budgets.json` |
| Разделы Player and PII, «player-service лежит», числа выдержки и канарейки | `README.md` |

### Чем проверены критерии

| Критерий | Тесты |
| --- | --- |
| AC-01 | `TestPersonalFieldsAreEncryptedInTheDatabase`, `TestSealedFieldOpensOnlyInItsPlace`, `TestWrappedKeyOpensForItsPlayerOnly`, `TestEverySealingDrawsANonceOfItsOwn`, `TestNewKeysRefusesWeakOrEqualSecrets` |
| AC-02 | `TestEmailIsFoundByTheBlindIndex`, `TestBlindIndexNormalizesTheEmailAndBindsTheBrand`, `TestFindPlayerAnswersByTheIndexOnly`, `TestFindPlayerNeedsNoKeyOfTheData`, `TestEveryFieldIsOpenedThroughOpen`, `TestTwoRegistrationsOfOneEmailLetOneIn` |
| AC-03 | `TestAfterEraseTheDataCannotBeRead` |
| AC-04 | `TestCanaryFindsTheMarkerInEveryForm`, `TestCanaryFailsOnAnEmptySource`, `TestCanaryReadsTheSpansOfTheRun`, `TestCanaryReadsEveryTopicFromItsStart`, `TestCanaryCopiesEveryTable`, `TestCanaryReadsTheDatabaseOfKeycloak`, `TestCanaryReadsKeycloakForTheRun`, `TestCanaryFailsOnAnEmptyKeycloakStore`, `TestCanarySearchesEverySourceItIsGiven` в `load/soak`; `TestNoEventCarriesPersonalData`; канарейка в каждой выдержке и smoke, CI тоже |
| AC-100001 | `TestStringPrintsTheMask`, `TestReplaceAttrMasksSensitiveKeys`, `TestAGroupNamedAsPersonalDataIsMasked`, `TestCollectorDeletesTheSensitiveKeys`, `TestLoggerMasksPersonalData`, `TestStartupLoggerMasksPersonalData`, `TestNoLogLineOrSpanOfACallHoldsPersonalData`, `TestPersonalDataOfABodyIsNotLogged` |
| AC-100002 | `TestEveryReadIsJournaled`, `TestTheJournalIsWrittenInTheTransactionOfTheRead` |
| AC-100003 | `TestErasureLeavesTheMoneyWhole` в `e2e`; `TestDeleteMeErasesThenRemovesTheUser`, `TestTheErasureRemovesTheLoginByItsRecordedID`, `TestMeRoutesCallPlayerServiceForThePlayerOfTheToken` в BFF; `TestTheErasureAnswersTheRecordedLogin` в player-service |

Сверх критериев: связь с пользователем — `TestRecordLoginIsChecked`, `TestARepeatOfTheSignUpGetsTheRecordedLogin`, `TestAStoredLoginIDIsUsedWithNoSearch`, `TestALoginWithNoStoredIDIsFoundBySearch`, `TestAStoredIDTheRealmLostIsMadeAnew`, `TestARetryAfterAFailedMembershipUsesTheStoredID`, `TestARepeatOfTheSignUpHandsTheStoredLoginOn`; мера горутин — `TestRequestsInFlightMakeNoSlopeOfTheGoroutines`, `TestALeakOfTwoGoroutinesAMinuteIsCaught`, `TestALeakOfBFFIsCaughtUnderItsRequests`, `TestAShortLastWindowIsNoMinimum`, `TestTheRequestsInFlightAreCounted`; регистрация — `TestARepeatOfTheSignUpAnswersTheRegistrationItStarted`, `TestAnotherKeyCannotTakeAnUnfinishedRegistration`, `TestAnExpiredRegistrationGivesItsEmailUp`, `TestOnlyTheHashOfTheKeyIsKept`, `TestFinishRegistrationAndTheKeyAreChecked`, `TestASignUpThatDidNotFinishIsFinishedByItsRepeat`; защита BFF — `TestAnUnknownEmailAsksTheRealmOnce`, `TestWrongPasswordsLockTheSignIn`, `TestARefusedClientIsNotAWrongPassword`, `TestTheRefreshRenewsTheTokens`, `TestAnAddressAboveItsLimitGets429`, `TestTheOpenRoutesHaveSlotsOfTheirOwn`, `TestSignInRefusalsAreAlikeInEveryHeader`, `TestSignUpAndSignInBoundTheirBody`; realm — `TestRealmAdminMakesALoginWithoutPersonalData` и соседние; `TestSetLimitsWritesAVersionOnlyForAChange`, `TestRequestsAreCheckedWithoutQuotingThem`, `TestACallAboveItsTurnsWaitsOutsideTheDatabase`, `TestAPanicGivesItsTurnBack`, `TestTheServiceKeepsNoMemoryPerCall`, `TestBetsAreTakenWhilePlayerServiceIsDown`; лимиты и порчи `pkg/standtest`.

### Числа выдержки

Приёмка — три выдержки окончательного кода на ноутбуке, `soak-20261213T031126Z`, `soak-20261213T031721Z` и `soak-20261213T032315Z`: все PASS, 127 проверок из 127, в каждой 117 регистраций, 5 удалений и ни одного запасного поиска пользователя. Отчёты приложены к задаче T-0015; в git каталога `load/reports` нет. Подробные меры игрока на ноутбуке README даёт по двум выдержкам раунда 3, `soak-20261212T084724Z` и `soak-20261212T085318Z`; прочерк — числа, которого из прогона не брали.

| Мера игрока | Ноутбук, раунд 3 | CI 49063921619 | `main`, CI 49065044939 | Бюджет |
| --- | --- | --- | --- | --- |
| Зарегистрировано / стёрто | 117 / 5 в каждой | — | — | |
| Версий игроков порождено / потеряно в `player.events` | 223 / 0, 222 / 0 | — | — | потеряно 0 |
| `/me` p99, мс | 5,3; 4,7 | 5,7 | 14,95 | 200 |
| Вход по почте через BFF p99, мс | 40,1; 37,5 | 59,8 | 80,4 | 1000 |
| Память player-service: наклон, МиБ/мин; пик, МиБ | footprint −0,03 и 0,66; 24,2 | RSS 0,193 | RSS 0,202 | 1; 100 |
| Куча player-service: наклон, МиБ/мин | −0,67 и 0,37 | — | — | 1 |
| Горутины BFF: минимумы окон 30 с; наклон | — | 80, 81, 81, 81, 81, 80; 0 | —; 0 | 1 |
| Повторы `POST /signup` / `DELETE /me` после 503 | — | 0 / 0 | 0 / 0 | 3 / 3 |
| Возраст outbox player-service, с | 0,006; 0 | — | — | 1 |
| Пул `player`: ожидание захватов, с; PgBouncer `player/player`, худшее ожидание, мс | 0; 0 | — | — | 1; 100 |
| Канарейка: совпадений маркера | 0 | 0 | 0 | 0 |

### Что нашлось по ходу

- Анализ: ключ из окружения и оговорка про бэкапы (PR-100297, DEC-100141); удаление, индекс, надгробие, журнал (PR-100298, DEC-100142); канарейка и выдержка через BFF (PR-100299, DEC-100143). Решения реализации — PR-100302, DEC-100144.
- Ревью раунда 1: `DELETE` не стирает байты — старые версии строк лежат в куче до `VACUUM`, а записи — в WAL, его архиве и на репликах; записано рядом с оговоркой о бэкапах в MEC-PII и ADR-100020.
- Решения владельца раунда 2: Keycloak без персональных данных, логин — `player_id` (PR-100303, DEC-100145); UUID v7 везде (PR-100304, DEC-100146); регистрация и вход через BFF, `FindPlayer`, клиент `pocketbook-bff-signin` (PR-100305, DEC-100147); пустой `player_id` у `FindPlayerRequest` (PR-100307, DEC-100149).
- Раунд 3: регистрация сначала в базе, повтор с тем же ключом, срок 24 ч; пара токенов; защита открытых маршрутов только в BFF; сужение служебного аккаунта BFF (PR-100308, DEC-100148). Детали — PR-100311, DEC-100150.
- Раунд 4: BFF больше не удаляет заведённый логин, когда членство в бренде не вышло, — логин остаётся без входа, повтор с тем же ключом его доводит; у регистрации 7 вызовов Keycloak, 8,25 с из 9,5. В `pocketbook-dev` отказ игроку стоит до проверки пароля. Ротация refresh-токенов не включена: k6 делит токен между виртуальными пользователями. Комментарий `Erase` в proto честен про бэкапы. Канон — PR-100322.
- Выдержка: наклон RSS player-service на macOS красил выдержки без утечки (1,70 и 1,41 МиБ/мин; 0,29–2,06 в семнадцати прогонах): Go отдаёт страницы `MADV_FREE_REUSABLE`, и `resident_size` их держит. Мера памяти на macOS — footprint, на Linux — RSS, у каждого процесса бюджет наклона кучи Go (DEC-100148 п.4). Прогрев перед нагрузкой проверен в девяти прогонах и не помог.
- Раунд 5: поиск пользователя служебным аккаунтом с узкими правами стоит ~70 мс при любом числе игроков, и на CI `DELETE /me` упирался в 750 мс (прогон 49045721503); Keycloak 26.8.2 не берёт заданный id. Связь игрока с пользователем живёт в player-service (`player_logins`, `RecordLogin`), BFF ходит к пользователю по id (открытая запись PR-100324); у регистрации 3 вызова player-service, 9,25 с из 9,5. Наклон горутин BFF 1,043 в том же прогоне — шум запросов в обработке и короткое последнее окно: мера по минимумам целых окон 30 с (DEC-100152). `realtime_goroutines_end_excess` 2 → 4 по CI; бюджеты повторов `POST /signup` и `DELETE /me` после 503. Канон раунда 5 — открытые правки PR-100325…PR-100330.
- Прогон CI 49026633488: наклон горутин BFF 1,091 давали соединения программы нагрузки к BFF — она теперь закрывает соединение, простоявшее 2 с, и обновляет токены через тот же клиент, разнеся их по прогону.
- Карточки: C-0015 (шум горутин realtime-service) решена мерой DEC-100152; C-0014 — идея хранилища ключей данных (Vault Transit); C-0013 (ложный 409 `IN_PROGRESS` из `pkg/idem`) в выдержках этапа не проявилась и остаётся открытой.
- Канон: в MEC-CONTRACTS — `FindPlayer` (PR-100310), `FinishRegistration` и `RecordLogin`.

### Что этот pull request не доказал

- Удаление в бэкапах, архиве WAL и на репликах: ключи данных живут в базе; стенд их не имеет (MEC-PII, ADR-100020; карточка C-0014).
- Ротации refresh-токенов нет: k6 делит токен между виртуальными пользователями (MEC-BFF, DEC-100151).
- Логины незавершённых регистраций — оборванных и просроченных — остаются в Keycloak, без персональных данных (MEC-PII).
- `pocketbook-dev` выдаёт, что `player_id` есть: логин игрока — 401 HTML, неизвестный — 400 JSON (MEC-BFF, DEC-100151).
- Поиск пользователя служебным аккаунтом с узкими правами стоит около 70 мс при любом числе игроков; он остался только запасным путём (MEC-PII). Остаточный риск `manage-organizations` — в MEC-BFF.
- `409 EMAIL_TAKEN` выдаёт, что почта в бренде занята; блокировку входа может вызвать любой, кто знает почту (MEC-PII, «Открыто»).
- UUID v7 во всём коде и правило линтера — отдельная задача после этапа (DEC-100146).
- Сроки хранения полей не заданы; логи сервисов в Loki на стенде не доставляются — канарейка читает их файлы.
