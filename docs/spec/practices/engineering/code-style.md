---
id: PRA-ENG-CODE-STYLE
rev: 2
class: canon
tier: 2
title: "Разработка: стиль кода"
owner: molof
reviewed: 2026-12-17
scope: [practices]
disciplines: [engineering]
---

# Разработка: стиль кода

Как пишется Go-код бэкенда, чтобы владелец объяснил любой файл без автора (PRA-ENG-READABLE). Слои сервиса и общие блоки задаёт ADR-100025, где что лежит — MEC-REPOSITORY, язык кода и комментариев — PRA-ENG-LANGUAGE, какое имя в коде у термина спеки — MEC-GLOSSARY. Правило цитируют по ID; что из него проверяет машина, сказано в нём самом и в PRA-STYLE-CHECKS, остальное держит ревью.

## Описание начинается со сводки {#PRA-STYLE-SUMMARY}

Описание объявления начинается с его имени, и первое предложение — сводка до 20 слов: что это и зачем. Подробности, если нужны, идут следующими предложениями. Экспортированное имя и пакет описаны всегда (revive `exported` и `package-comments`), описание объявления кончается точкой (godot); длину сводки держит ревью.

Было:

```go
// newAPI returns the API over its dependencies: the clients of
// wallet-service and of player-service, the users of the realm, the Redis
// of the catalog and of the counters, the keys of the realm and the signer
// of the tickets. now is the clock of the tokens, of the counters and of the
// tickets.
```

Стало:

```go
// newAPI wires the API. now is the clock for tokens, rate counters and tickets.
```

## Комментарий говорит причину {#PRA-STYLE-REASON}

Комментарий говорит то, чего код не показывает сам: причину решения, неочевидное ограничение, инвариант. Пересказ объявления удаляется: у неэкспортированного имени, которое объясняет себя само, описания нет. Короткая пометка в несколько слов допустима. Держит ревью.

Было: `// request is one request of a test.` и `// liveMarket is one market of a live event.` Стало: оба комментария удалены.

Образец — `pkg/ticket`:

```go
// maxLength bounds what Verify reads: a ticket is a few hundred bytes,
// and the text comes from a client.
```

## Притяжательный падеж вместо цепочки «of» {#PRA-STYLE-NOUNS}

Притяжательный падеж и составное существительное вместо цепочки «of»: `guard's deadline`, `body limit`, `selection count`. Три «of» в одном предложении — повод его переписать. Держит ревью.

Было:

```go
// open runs a route that takes no token: the same deadline, watchdog and
// bound of the body as guard, and instead of the checks of a token, of a
// right and of the limit of a player, who has no token yet, the check of
// the origin on a route of the session of the browser, 403 CSRF, then the
// limit of the address the request comes from, 429 above it.
```

Стало:

```go
// open serves a token-free route: guard's deadline, watchdog and body
// limit; then, in place of the token, right and player checks, an Origin
// check on browser-session routes (403) and a per-address rate limit (429).
```

Было: `// The kind of a market and of its selections is a function of the place of the market and of the number of its selections: the feed of a seed is the same whatever the kinds are.` Стало: `// A market's kind follows from its position and selection count alone, so the kinds leave a seed's feed unchanged.`

## Номеров процесса в коде нет {#PRA-STYLE-NO-PROCESS}

Номеров задач `T-NNNN`, карточек `C-NNNN`, записей очереди `PR-NNNNNN`, кругов ревью (`round N`) и ревью (`review #N`) в Go-файлах нет — ни в комментариях, ни в строках: как шла работа, хранит история git. Проверка — поиск в `make style`, фикстура `testdata/processnumbers`.

Было: `// T-0015, round 2: the logger of the last line a command writes when it fails, before or without its telemetry, masks as the one of the service.` Стало: `// A command's last-line logger, used before or without telemetry, masks personal data as the service logger does.`

## ID спеки — только канон и только в описании пакета {#PRA-STYLE-SPEC-IDS}

Из ID спеки код называет только канон — `DOM-`, `MEC-`, `RULE-`, `PRA-`, `ADR-` — и только в описании пакета, одной строкой: по ней читатель находит, где записаны правила пакета. Решения `DEC-`, этапы `RM-` и критерии `AC-` в комментариях не упоминаются: они рассказывают, как код пришёл к своему виду, а это история. Строки логов, ошибок и help метрик — поведение, и правило их не трогает. Проверка — `tools/codestyle`, фикстура `testdata/codestyle`.

Было:

```go
// rights is the table "role -> operations" of MEC-BFF, for the routes of
// RM-0007, the void of RM-0009, the profile of RM-0010, the session of the
// browser and the back-office of stage 11. …
```

Стало:

```go
// rights maps each operation to the roles that may perform it. A role
// missing from an operation's row is answered 403.
```

Было:

```go
// RM-0007 AC-01: the refusals of access differ. …
```

Стало:

```go
// Access refusals differ: 401 without a token, 403 without the right, 429 over the limit.
```

## Описание пакета {#PRA-STYLE-PACKAGE-DOC}

Описание пакета говорит, что пакет такое, чем владеет, чего не делает никогда и какой он слой (ADR-100025), как у `pkg/money` и `pkg/latch`. Описание длиннее десяти строк лежит в `doc.go`. Справочный текст — договор с вызывающим, порядок блокировок, правила статусов — живёт в каноне, и описание пакета называет его строкой ID. Держит ревью.

Было: описание пакета `ledger` — 127 строк, комментариев в файле больше, чем кода. Стало: первый абзац и таблица семи операций; договор и порядок блокировок — в MEC-LEDGER.

Было: описание типа `Line` в line-service — 50 строк о статусах рынка, забывании и версиях. Стало: первый абзац и список статусов; правила забывания — в MEC-LINE.

## Имя теста и счёт тестов {#PRA-STYLE-TEST-NAMES}

Тест называется `TestX` или `TestX_condition` и не длиннее 40 знаков: `X` — то, что тест проверяет, `condition` начинается со строчной буквы. В `internal/` и `pkg/` `X` объявлен в пакете — тип, функция, метод, переменная или константа, регистр не важен: `TestPlace` проверяет неэкспортированную `place`. Вне них — в `cmd/`, `e2e/`, `load/`, `tools/` — тест проверяет программу целиком, и проверяется только форма. Случаи — подтесты `t.Run` со строчными метками, данные — в таблице; описание теста не повторяет его имя. Форму и `X` проверяет `tools/codestyle`, фикстура `testdata/codestyle`; остальное держит ревью.

Тест не пропадает незаметно: `make test` считает тесты и подтесты, прошедшие в `go test -json ./...`, и падает, если их меньше `PASSED_TESTS_BASELINE` в `Makefile`. Тесты переносят, переименовывают и сводят в таблицы; изменение, которое убирает тест нарочно, снижает число в том же коммите.

Было: `TestLineReaderIsReadyWhenATombstoneEndsACompactedPartition`, 58 знаков. Стало: `TestLineReader_tombstoneEndsPartition`.

## Тестовый пакет ловит утечку горутин {#PRA-STYLE-LEAKS rev=2}

Тестовый пакет в `cmd/`, `internal/`, `pkg/`, `e2e/`, `proto/` и `load/` падает, если после его тестов осталась горутина: у пакета есть `TestMain`, который вызывает `goleak.VerifyTestMain` или `standtest.Run` — тот поднимает стенд, гоняет тесты и заканчивает той же проверкой goleak. `TestMain` может лежать и во внешнем тестовом пакете. Утечка — критический дефект (PRA-ENG-STABILITY), и тест, который её оставил, красит пакет, а не проходит. `tools/` держит программы сборки, и правило их не касается. Проверка — `tools/codestyle`, фикстура `testdata/codestyle`: пакет `ledger`, чей `TestMain` только вызывает `m.Run()`, отвергается, пакет `journal` с проверкой во внешнем тестовом пакете проходит.

Было: 24 тестовых пакета — новые пакеты слоёв, как `internal/wallet/grpcapi` и `internal/realtime/hub`, программы в `cmd/`, часть `pkg/` и `proto/` — шли без такого `TestMain`, и тест, оставивший горутину, проходил. Стало: у каждого `main_test.go` с `goleak.VerifyTestMain`.

## Пороги сложности и длины {#PRA-STYLE-THRESHOLDS}

Продакшн-код: gocognit 20, gocyclo 15, funlen 80 строк и 50 операторов, nestif 3, maintidx 25, lll 160 (`.golangci.style.yml`). Тесты: gocognit 30, gocyclo 20, nestif 3 (`.golangci.style-tests.yml`); таблица случаев и её проверки длиннее продакшн-кода, поэтому длину теста порог не ограничивает. Написанный руками продакшн-файл Go — не больше 600 строк кода; пустые строки и строки-комментарии не в счёт. Функция сверх порога делится по шагам, файл — по частям того, что он делает. Горячий путь остаётся одной транзакцией (ADR-100012): делится функция, а не транзакция. Фикстуры — `testdata/thresholds` и `testdata/filelength`.

Было: `Register` player-service — 128 строк, gocognit 44, в файле почти в тысячу строк. Стало: правила полей — в домене игрока, сценарий регистрации — в `app/`, запись — в `store/`, метод gRPC только переводит запрос и ошибку.

## Код пишется один раз {#PRA-STYLE-ONCE}

Повтор от 150 токенов между любыми двумя Go-файлами — клон, и у общего кода одно место: блок в `pkg/` или функция пакета. dupl идёт по всему Go-коду, кроме сгенерированного (`gen/`, пакеты sqlc) и `testdata/`, по всем файлам сразу: внутри golangci-lint он сравнивал бы пакет только с самим собой, а копии, которые важны, лежат в разных сервисах. Фикстура — `testdata/clones`, две копии в разных пакетах.

Было: перехватчик gRPC player-service — байт в байт копия перехватчика wallet-service. Стало: один сервер с перехватчиком в `pkg/grpcx` (MEC-PACKAGES).

## Ошибки, контекст и логи {#PRA-STYLE-ERRORS}

- Отказ домена — значение `ErrX` или тип в доменном пакете; в код gRPC или HTTP его переводит одно место транспорта.
- Обёртка называет операцию: `fmt.Errorf("place bet: %w", err)`. Ошибку либо возвращают, либо пишут в лог там, где её обработали, но не то и другое.
- Контекст — первый параметр; в структуре он не хранится, кроме цикла, который им живёт; срок задаёт транспорт.
- Лог — `slog` из `pkg/obs`: сообщение — постоянная строка, данные — в атрибутах, персональных данных нет (MEC-PII).

Держит ревью. Было: в BFF два переводчика отказов gRPC в ответ HTTP, `writeCallError` и `writePlayerError`. Стало: одна таблица кодов.

## ID, деньги и коэффициент — свои типы {#PRA-STYLE-TYPES rev=2}

ID сущности — тип из `pkg/ids`: `BetID`, `PlayerID`, `BrandID` и остальные (MEC-PACKAGES); `uuid.UUID` и `uuid.NullUUID` остаются у строк и параметров sqlc, в неэкспортированном коде и в механизмах `pkg/`. Необязательный ID — указатель на тип ID, `nil` — «не назван»: нулевой ID этого не значит, и забытый ID не становится выборкой по всему бренду (DEC-100212). Матч и конверт события — разные типы, `ids.MatchID` и `ids.EventID`, хотя proto зовёт матч `event_id` (MEC-GLOSSARY). Сумма со своей валютой — `money.Money`, несколько сумм одной валюты — одна `money.Currency` рядом с `money.Amount`; коэффициент — `money.Odds`; строки валюты в сигнатурах нет. Типы ID берут сервисы, которые разбирают ID; BFF, realtime-service и `pkg/ticket` держат ID строками и не разбирают их. Денежные типы берут wallet-service и settlement-service, `Currency` — и player-service; line-service, realtime-service, BFF и feed-simulator держат коэффициент своей записью: линия пишет «1.90» (DEC-100210, DEC-100211).

Проверка — `tools/codestyle`: в коде под `internal/`, тестовые пакеты и файлы `_test.go` тоже, то, что видит другой пакет, не называет `uuid.UUID` и `uuid.NullUUID`, под каким бы именем файл ни импортировал `github.com/google/uuid`: сигнатура экспортированной функции; у экспортированного типа — экспортированные поля и методы и параметры типа, а тип, который не структура и не интерфейс, — целиком; тип экспортированной переменной — объявленный, а без него тот, что выписан в её значении. Тело функции и неэкспортированный код не проверяются. Исключение одно — код, который генерирует sqlc, с заголовком `// Code generated by sqlc. DO NOT EDIT.` перед `package`; код других генераторов, как mockgen, проверяется. Фикстура — `testdata/codestyle`. Что подмена не компилируется, доказывает фикстура `testdata/typedids` в `make lint`: шаг падает, если сборка отвергла её не ровно столько раз, сколько в ней подмен. Остальное держит ревью.

Было: `Payout(outcome, stake, odds)` в `betting` и `settle.Bet` держали ставку и коэффициент одним типом `money.Amount`, и вызов с переставленными аргументами компилировался; ставку от игрока не отличали 269 голых `uuid.UUID` в 61 файле продакшн-кода. Стало: коэффициент — `money.Odds`, ID — типы `pkg/ids`, и перестановка — ошибка компиляции.

## Проверки и исключения {#PRA-STYLE-CHECKS rev=6}

Проверяемое держит `make style` — первый шаг `make lint`, а значит, и CI. Проверок шесть:

1. пороги и комментарии — golangci-lint с `.golangci.style.yml` для продакшн-кода (пороги, godot, revive `exported` и `package-comments`) и с `.golangci.style-tests.yml` для тестов (пороги и godot);
2. глушащие директивы — поиск по Go-файлам: `//nolint:` со списком, где есть линтер стиля или `all`, `//revive:disable`, `//gocognit:ignore` и `//gocyclo:ignore`. Основная конфигурация `.golangci.yml` принимает `//nolint` с именем линтера и причиной, поэтому директиву, которая заглушила бы проверку стиля, ищет отдельный шаг;
3. клоны — dupl;
4. номера процесса — поиск по Go-файлам, строки тоже;
5. имена тестов, ID спеки в комментариях, проверка утечек в каждом тестовом пакете, `uuid.UUID` и `uuid.NullUUID` в экспортированном коде `internal/` (PRA-STYLE-TYPES) и словарь MEC-GLOSSARY, каждое имя Go которого в `docs/spec/platform/glossary.md` есть в коде, — `tools/codestyle`. Проверка словаря читает только таблицы с заголовком ровно `| Термин | Имя в коде | Каталог | Канон |`, и словарь без такой таблицы — ошибка, а не пропуск;
6. длина продакшн-файла.

У каждой проверки фикстура в `testdata/` — у первой `thresholds` и `comments`, у остальных `suppressions`, `clones`, `processnumbers`, `codestyle`, `filelength`: код, который нарушает правило нарочно; фикстура порога превышает его на единицу, у словаря — `testdata/codestyle/glossary.md` с одним именем, которого в коде нет, и проверка отвергает её ровно раз, а в `suppressions` каждая форма директивы стоит своей строкой и последняя глушит линтер не из стиля — её поиск находить не должен. Шаг падает, если проверка отвергла фикстуру не ровно столько раз, сколько та нарушает: проверка, которая перестала ловить или ослабла, не проходит молча. Фикстуры идут через тот же список исключений, что и код, поэтому исключение, которое их проглотило, тоже роняет шаг.

Каталог, не приведённый к стилю, называется в `STYLE_EXCEPTIONS` в `Makefile`, и все шесть проверок его пропускают — кроме проверки словаря: словарь называет объявления, а не каталоги, и список к ней не применяется. Запись — один каталог без подкаталогов, поэтому новый пакет проверяется с первого дня. До проверок шаг падает на записи, в каталоге которой нет своих Go-файлов: каталог, опустевший при переносе, не остаётся в списке. Клон двух каталогов вне списка роняет шаг, даже если третья копия ещё в списке. Список только сокращается и после этапа 12 пуст (RM-100002): стиль держит весь Go-код, программу выдержки тоже. Механизм остаётся; каталог попадает в список только решением владельца. Других исключений нет: в конфигурациях стиля нет исключений по каталогам, а директиву, которая глушит линтер стиля, находит вторая проверка.
