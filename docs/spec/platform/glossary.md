---
id: MEC-GLOSSARY
rev: 2
class: canon
tier: 2
title: "Словарь: термины спеки и имена в коде"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-18
links:
  depends_on: [MEC-REPOSITORY]
---

# Словарь: термины спеки и имена в коде

Спека пишет по-русски, код — по-английски (RULE-ENGLISH-IN-CODE). Словарь ставит рядом термин канона, имя, под которым он живёт в коде, каталог этого имени и документ канона, где термин определён: ревьюер и владелец находят место в коде, не гадая о переводе. Правил словарь не задаёт — они в документе из столбца «Канон».

## Как читать и проверять

Строка таблицы — одно имя Go. «Имя в коде» — объявление верхнего уровня пакета из столбца «Каталог» (тип, функция, константа или переменная) или `Тип.Член` — поле или метод типа, объявленного там. «Каталог» — один каталог от корня репозитория. «Канон» — ID документа или правила канона, где термин определён. У таблиц ровно эти четыре столбца в этом порядке.

Словарь называет только то, что уже есть в коде `main`. `tools/codestyle` в `make style` читает таблицы и роняет шаг, если имени нет в Go-файлах каталога, тесты не в счёт (PRA-STYLE-CHECKS). Поэтому имя, которое код убирает или переименовывает, сначала уходит из словаря, а новое попадает в словарь после того, как код с ним влит.

Неэкспортированное имя стоит в словаре, когда другого имени у термина в коде нет: счёт и виды счетов, матч в линии.

## Матч, событие и конверт

В спеке матч — то, на что принимают ставки, а событие — сообщение Kafka. Контракты называют матч событием: в proto это поле `event_id` у `OddsReceived`, `ResultReported`, `EventDescribed` и `LineUpdated` и ключ каталога `catalog:event:<event_id>` (MEC-CONTRACTS). Так же матч зовут line-service (`State.Event`, тип `event`), BFF (`Reader.Events`), realtime-service (`EventSnapshot.EventID`) и feed-simulator (`Params.Events` — число матчей сценария); колонка `event_id` таблицы `settlement.results` — тоже матч.

А `event_id` конверта — идентификатор самого сообщения, UUID v7: по нему inbox отбрасывает повтор (MEC-OUTBOX). В settlement-service поле `EventID` у `Accepted`, `Voided` и `Result` — именно он, а матч результата — `Result.MatchID`. Встретив в коде `Event` или `EventID`, проверьте, о чём речь: о матче или о сообщении. `pkg/ids` даёт им разные типы, `MatchID` и `EventID` (DEC-100210), и подмена одного другим не компилируется.

## ID сущностей

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| ID бренда | `BrandID` | `pkg/ids` | MEC-PACKAGES |
| ID игрока | `PlayerID` | `pkg/ids` | MEC-PACKAGES |
| ID ставки | `BetID` | `pkg/ids` | MEC-PACKAGES |
| ID исхода | `SelectionID` | `pkg/ids` | MEC-PACKAGES |
| ID рынка | `MarketID` | `pkg/ids` | MEC-PACKAGES |
| ID матча, в proto `event_id` | `MatchID` | `pkg/ids` | MEC-PACKAGES |
| ID операции ledger | `OperationID` | `pkg/ids` | MEC-PACKAGES |
| ID конверта события Kafka | `EventID` | `pkg/ids` | MEC-PACKAGES |

## Деньги

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Сумма денег | `Amount` | `pkg/money` | MEC-LEDGER |
| Разбор суммы из строки | `Parse` | `pkg/money` | MEC-LEDGER |
| Умножение со знаками после 18-го в сторону нуля | `Amount.MulTrunc` | `pkg/money` | MEC-LEDGER |
| Знаки суммы после запятой | `Amount.Places` | `pkg/money` | MEC-BET-PLACEMENT |
| Валюта | `Currency` | `pkg/money` | MEC-LEDGER |
| Разбор валюты: от 1 до 8 байт текста | `ParseCurrency` | `pkg/money` | MEC-LEDGER |
| Предел длины валюты в байтах | `MaxCurrencyBytes` | `pkg/money` | MEC-PACKAGES |
| Нет валюты | `Currency.IsZero` | `pkg/money` | MEC-PACKAGES |
| Сумма в своей валюте | `Money` | `pkg/money` | MEC-LEDGER |
| Сумма в валюте, без пустой валюты | `New` | `pkg/money` | MEC-PACKAGES |
| Сумма в `Money` | `Money.Amount` | `pkg/money` | MEC-PACKAGES |
| Валюта в `Money` | `Money.Currency` | `pkg/money` | MEC-PACKAGES |
| Коэффициент | `Odds` | `pkg/money` | MEC-LEDGER |
| Разбор коэффициента больше 1 | `ParseOdds` | `pkg/money` | MEC-PACKAGES |
| Коэффициент не больше 1 | `ErrOddsNotAboveOne` | `pkg/money` | MEC-PACKAGES |
| Пополнение | `Deposit` | `internal/wallet/ledger` | MEC-LEDGER |
| Холд | `Reserve` | `internal/wallet/ledger` | MEC-LEDGER |
| Снятие холда | `Release` | `internal/wallet/ledger` | MEC-LEDGER |
| Проигрыш | `Lose` | `internal/wallet/ledger` | MEC-LEDGER |
| Выигрыш | `Win` | `internal/wallet/ledger` | MEC-LEDGER |
| Перерасчёт | `Resettle` | `internal/wallet/ledger` | MEC-LEDGER |
| Возврат рассчитанной ставки | `Void` | `internal/wallet/ledger` | MEC-LEDGER |
| Ручной расчёт в ledger | `SettleManually` | `internal/wallet/ledger` | MEC-LEDGER |
| Операция | `Operation` | `internal/wallet/ledger` | MEC-LEDGER |
| Проводка | `Entry` | `internal/wallet/ledger` | MEC-LEDGER |
| Счёт | `account` | `internal/wallet/ledger` | MEC-LEDGER |
| Счёт игрока cash | `accountCash` | `internal/wallet/ledger` | MEC-LEDGER |
| Счёт игрока hold | `accountHold` | `internal/wallet/ledger` | MEC-LEDGER |
| Долг игрока | `accountDebt` | `internal/wallet/ledger` | MEC-LEDGER |
| Баланс | `Balance` | `internal/wallet/ledger` | MEC-LEDGER |
| Версия баланса | `Balance.Version` | `internal/wallet/ledger` | MEC-LEDGER |
| Денег не хватает | `ErrInsufficientFunds` | `internal/wallet/ledger` | MEC-LEDGER |
| Холд ставки не совпал | `ErrNotHeld` | `internal/wallet/ledger` | MEC-LEDGER |
| Сверка ledger | `Reconcile` | `internal/wallet/ledger` | MEC-LEDGER-RECONCILE |

## Ставка

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Ставка | `Bet` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Сумма ставки | `Bet.Stake` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Исход ставки | `Selection` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Коэффициент ставки | `Selection.Odds` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Версия коэффициента | `Selection.OddsVersion` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Защёлка приёма | `Bet.AcceptedAt` | `internal/wallet/betting` | MEC-BET-STATUS |
| Защёлка расчёта | `Bet.SettledAt` | `internal/wallet/betting` | MEC-BET-STATUS |
| Защёлка возврата | `Bet.VoidedAt` | `internal/wallet/betting` | MEC-BET-STATUS |
| Защёлка ручного расчёта | `Bet.ManualAt` | `internal/wallet/betting` | MEC-BET-STATUS |
| Статус ставки — проекция защёлок | `Bet.Status` | `internal/wallet/betting` | MEC-BET-STATUS |
| Исход расчёта: win, lose, void | `Outcome` | `internal/wallet/betting` | MEC-SETTLEMENT |
| Отказ по бизнес-правилу | `Refusal` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Коэффициент изменился | `OddsChanged` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Границы ставки | `StakeBounds` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Настройки бренда | `Brand` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Валюта бренда | `BrandCurrency` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Дневной лимит игрока | `Player.DailyStake` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Строка дня | `Day` | `internal/wallet/store` | MEC-BET-PLACEMENT |
| Запрос приёма ставки | `BetRequest` | `internal/wallet/app` | MEC-BET-PLACEMENT |
| Приём ставки | `Wallet.PlaceBet` | `internal/wallet/app` | MEC-BET-PLACEMENT |
| Возврат ставки | `Wallet.VoidBet` | `internal/wallet/app` | MEC-BET-STATUS |
| Ручной расчёт | `Wallet.SettleBetManually` | `internal/wallet/app` | MEC-SETTLEMENT |

## Линия и фид

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Линия | `Line` | `internal/line/line` | MEC-LINE |
| Матч в линии | `event` | `internal/line/line` | MEC-LINE |
| Состояние исхода в линии | `State` | `internal/line/line` | MEC-LINE |
| Матч исхода | `State.Event` | `internal/line/line` | MEC-LINE |
| Статус рынка | `Status` | `internal/line/line` | MEC-LINE |
| Маржа | `ParseMargin` | `internal/line/line` | MEC-LINE |
| Описание матча | `Match` | `internal/line/line` | MEC-LINE |
| Вид и параметр рынка или исхода | `Kind` | `internal/line/line` | MEC-LINE |
| Проход по линии и забывание | `Line.Due` | `internal/line/line` | MEC-LINE |
| Каталог событий в Redis | `Catalog` | `internal/line/catalog` | MEC-LINE |
| Запись LineUpdated | `Writer` | `internal/line/app` | MEC-LINE |
| Восстановление из сжатых топиков | `Restore` | `internal/line/events` | MEC-LINE |
| Сценарий фида | `Scenario` | `internal/feedsim/scenario` | MEC-LINE |
| Сырой коэффициент в сотых | `OddsScale` | `internal/feedsim/scenario` | MEC-LINE |
| Копия линии в кошельке | `Line` | `internal/wallet/betting` | MEC-BET-PLACEMENT |
| Проверка ставки по копии линии | `Line.Check` | `internal/wallet/betting` | MEC-BET-PLACEMENT |

## Расчёт

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Результат рынка | `Result` | `internal/settlement/settle` | MEC-SETTLEMENT |
| Версия результата | `Result.Version` | `internal/settlement/settle` | MEC-SETTLEMENT |
| Матч результата | `Result.MatchID` | `internal/settlement/settle` | MEC-SETTLEMENT |
| ID конверта события | `Result.EventID` | `internal/settlement/settle` | MEC-CONTRACTS |
| Принятая ставка | `Accepted` | `internal/settlement/settle` | MEC-SETTLEMENT |
| Выплата ставки | `Bet.Payout` | `internal/settlement/settle` | MEC-SETTLEMENT |
| Выплата не помещается | `ErrPayoutTooLarge` | `internal/settlement/settle` | MEC-SETTLEMENT |
| Задание расчёта | `Job` | `internal/settlement/store` | MEC-SETTLEMENT |
| Расчёт ставок в settlement-service | `Settler` | `internal/settlement/app` | MEC-SETTLEMENT |
| Применение расчёта в wallet-service | `Settler` | `internal/wallet/app` | MEC-SETTLEMENT |
| Версия результата у ставки | `Bet.ResultVersion` | `internal/wallet/betting` | MEC-SETTLEMENT |

## Игрок и персональные данные

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Профиль игрока | `Player` | `internal/player/profile` | MEC-PII |
| Статус игрока | `Status` | `internal/player/profile` | MEC-PII |
| Запись журнала чтений | `Access` | `internal/player/profile` | MEC-PII |
| Регистрация | `Players.Register` | `internal/player/app` | MEC-PII |
| Удаление игрока | `Players.Erase` | `internal/player/app` | MEC-PII |
| Персональное значение с маской | `String` | `pkg/pii` | MEC-PII |
| Шифрование поля | `Seal` | `pkg/pii` | MEC-PII |
| Открытие поля | `Open` | `pkg/pii` | MEC-PII |
| Ключ данных игрока | `NewDataKey` | `pkg/pii` | MEC-PII |
| Обёртка ключа данных | `Keys.Wrap` | `pkg/pii` | MEC-PII |
| Слепой индекс почты | `Keys.BlindIndex` | `pkg/pii` | MEC-PII |
| Проекция игрока в кошельке | `Player` | `internal/wallet/betting` | MEC-PROJECTIONS |
| Применение проекции игрока | `ApplyPlayer` | `internal/wallet/store` | MEC-PROJECTIONS |

## События

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Запись события в outbox | `Add` | `pkg/outbox` | MEC-OUTBOX |
| Событие outbox | `Event` | `pkg/outbox` | MEC-OUTBOX |
| Relay | `Relay` | `pkg/outbox` | MEC-OUTBOX |
| Аренда relay | `RelayConfig.LeaseTTL` | `pkg/outbox` | MEC-OUTBOX |
| Отметка inbox | `Inbox.Record` | `pkg/inbox` | MEC-OUTBOX |
| Ключ идемпотентности | `Key` | `pkg/idem` | MEC-IDEMPOTENCY |
| Хэш запроса | `HashOf` | `pkg/idem` | MEC-IDEMPOTENCY |
| Ключ с другим телом | `ErrKeyReused` | `pkg/idem` | MEC-IDEMPOTENCY |
| Переход защёлки | `Transition` | `pkg/latch` | MEC-BET-STATUS |
| Статус по приоритету защёлок | `Status` | `pkg/latch` | MEC-BET-STATUS |
| Потребитель Kafka | `Consumer` | `pkg/kafkax` | MEC-KAFKA |
| Tombstone | `HandleWithTombstones` | `pkg/kafkax` | MEC-PROJECTIONS |
| Ошибка, которую повтор не исправит | `Permanent` | `pkg/kafkax` | MEC-KAFKA |
| Возврат из DLQ | `Replay` | `pkg/kafkax` | MEC-KAFKA |

## Вход и доступ

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Кто назван проверенным токеном | `Identity` | `internal/bff/access` | MEC-BFF |
| Роль | `Role` | `internal/bff/access` | MEC-BFF |
| Root | `RoleRoot` | `internal/bff/access` | MEC-BFF |
| Операция таблицы прав | `Operation` | `internal/bff/access` | MEC-BFF |
| Проверка права | `Identity.May` | `internal/bff/access` | MEC-BFF |
| Бренд, названный запросом | `InNamedBrand` | `internal/bff/access` | MEC-BFF |
| Лимит запросов | `Limiter` | `internal/bff/ratelimit` | MEC-BFF |
| Блокировка после неверных паролей | `Lockout` | `internal/bff/ratelimit` | MEC-BFF |
| Каталог для клиента | `Reader` | `internal/bff/catalog` | MEC-BFF |
| Билет realtime-service | `Signer` | `pkg/ticket` | MEC-REALTIME |
| Билет гостя | `Claims.Guest` | `pkg/ticket` | MEC-REALTIME |

## Realtime

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Хаб экземпляра | `Hub` | `internal/realtime/hub` | MEC-REALTIME |
| Подписка на топик | `Hub.Subscribe` | `internal/realtime/hub` | MEC-REALTIME |
| Копия линии в realtime-service | `Line` | `internal/realtime/line` | MEC-REALTIME |
| Снимок | `Line.Snapshot` | `internal/realtime/line` | MEC-REALTIME |
| Дельта | `Delta` | `internal/realtime/line` | MEC-REALTIME |
| Личные события игрока | `Read` | `internal/realtime/personal` | MEC-REALTIME |

## Обвязка процесса

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Сторож циклов | `Watchdog` | `pkg/obs` | PRA-STAB-WATCHDOG |
| Проход по тикеру под сторожем | `Watchdog.Every` | `pkg/obs` | PRA-STAB-WATCHDOG |
| Запуск сервиса | `Main` | `pkg/svc` | MEC-PACKAGES |
| Пул PostgreSQL с явным пределом | `Open` | `pkg/pgpool` | MEC-CONNECTION-LIMITS |
| Отказ gRPC с причиной | `Refusal` | `pkg/grpcx` | MEC-PACKAGES |
