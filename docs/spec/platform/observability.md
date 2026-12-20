---
id: MEC-OBSERVABILITY
rev: 18
class: canon
tier: 2
title: "Observability"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-09
---

# Observability

Цель: по одному `bet_id` или `trace_id` за минуту ответить, что произошло со ставкой: где она была, сколько ждала на каждом шаге и какие проводки породила.

| Сигнал | Инструмент | Что обязательно |
| --- | --- | --- |
| Трейсы | OpenTelemetry SDK, Collector, Tempo | Один трейс от HTTP-запроса через gRPC, outbox и Kafka до проводки в ledger |
| Метрики | Prometheus | Гистограммы длительности, счётчики по статусам, бизнес-метрики, рантайм Go |
| Логи | `slog` в JSON, Loki | В каждой строке `trace_id`, `span_id`, `bet_id`; персональных данных нет |
| Профили | Pyroscope | MEC-OBSERVABILITY-PROFILES |

Трейс не должен рваться на асинхронных границах. В Kafka контекст едет в заголовке `traceparent`. В outbox он сохраняется в строке таблицы, и relay восстанавливает его при публикации. Из точки на графике открывается конкретный трейс (exemplar), из трейса открываются логи по `trace_id`.

`trace_id` и `span_id` лежат в корне строки лога у любого логгера, в том числе суженного группой (`WithGroup`): строка любого логгера находится по идентификатору трейса одинаково.

Логгер `pkg/obs` у каждого сервиса пишет маской `***` атрибут, имя которого после последней точки — одно из `pii.SensitiveKeys`, и любой атрибут группы с таким именем (`ReplaceAttr`, MEC-PII, RM-0010). Тот же логгер с теми же масками пишет последнюю строку процесса, который не смог запустить телеметрию (`obs.NewLogger`).

Запрос, обработчик которого запаниковал, получает завершённый спан с ошибкой, отметку 500 в счётчике по статусам и строку уровня error с `trace_id`. Статус в телеметрии — 500 при любой панике, в том числе когда обработчик уже начал ответ. У спана, как и у любого запроса, один атрибут — код ответа; событий с текстом паники в нём нет. Строку о панике пишет сам middleware `pkg/obs`: к полям строки о запросе в ней добавлены текст паники и стек. Текст паники задаёт код сервиса: данные игрока, положенные в него, попадут в лог. Записав телеметрию, middleware обрывает ответ стандартным сигналом (`http.ErrAbortHandler`), при котором net/http закрывает соединение молча и своей строки с адресом клиента не пишет. Клиент видит обрыв соединения, ответа 500 он не получает.

Каждый вызов gRPC получает серверный спан. Если в метаданных вызова пришёл `traceparent`, спан становится дочерним к трейсу вызывающего; строки лога вызова и события, которые он пишет в outbox, несут этот спан дальше. Имя спана — метод, атрибут один — код ответа `rpc.status_code`. Ошибкой спан помечается только на кодах, которыми не справился сервер: `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`, `UNAVAILABLE`, `DATA_LOSS` — как 5xx у HTTP, и такой трейс Collector сохраняет. Остальные коды значат, что запрос клиента неверен или пришёл не ко времени (ключ занят или переиспользован): по соглашениям OpenTelemetry для gRPC-сервера это не ошибка сервера. Отказ по правилу — вовсе не код, а ответ. Каждый вызов оставляет строку лога: метод, код, длительность. Обработчик, который запаниковал, отвечает `INTERNAL` и пишет строку уровня error со стеком; сервер работает дальше (DEC-100113).

BFF начинает трейс на входе: `traceparent` и `tracestate` запроса клиента он удаляет до middleware `pkg/obs`, и каждый запрос к API — новый трейс. Иначе клиент выбирал бы `trace_id` BFF и сервисов за ним, а с ним и трейсы, которые сохраняет Collector. Middleware `pkg/obs` входящий `traceparent` по-прежнему продолжает: так должен поступать сервис внутри стенда. Каждый вызов wallet-service и player-service из BFF — клиентский спан трейса запроса. Имя, атрибут и коды ошибки у него те же, что у серверного. Ошибку кошелька и player-service BFF пишет в лог строкой с методом и кодом: на ответы 4xx уровнем info, на 5xx — warn и ещё с текстом статуса. Текст 4xx в лог не идёт: в `INVALID_ARGUMENT` кошелёк цитирует ввод клиента. Секретов и тел запросов в логах и трейсах BFF нет (MEC-BFF).

Каждая операция ledger — свой спан `ledger.<вид>` (`ledger.hold`, `ledger.deposit`, …), дочерний к спану вызова или обработчика, который её делает. Атрибут у спана один — `ledger.operation`, вид операции; игрока и сумм в нём нет. Отказ ledger, например «недостаточно средств» (MEC-LEDGER), — это ответ, а не сбой: спан им ошибкой не помечается. Ошибкой спан помечает любая другая ошибка операции. Своей телеметрии у ledger нет: спан создаёт провайдер трейсов родителя, и вызов без спана — так ledger зовут его тесты — спана не оставляет.

Что ставка проходит одним трейсом от REST до ledger, проверяет тест `e2e/trace_test.go` (stage-07-bff/AC-02). BFF и wallet-service работают в нём в одном процессе с одним провайдером трейсов. У серверного спана запроса в BFF, клиентского спана вызова, серверного спана вызова в кошельке и спана холда в ledger один `trace_id`, и цепочка родителей от ledger до запроса не рвётся.

realtime-service в трейс ставки не входит: Kafka он читает без спанов, сообщения соединения спанов не создают. Спан есть только у рукопожатия: серверный `GET /ws`, корень нового трейса, атрибут один — код ответа: 101 при апгрейде, 401, 403 или 503 при отказе; ошибкой он помечается, только если не удался сам апгрейд. Пропущенное сообщение Kafka оставляет строку уровня error с топиком, партицией, offset, `event-type` и причиной, без тела (MEC-REALTIME).

## Выборка трейсов

- Сервисы отправляют все спаны. Первым на них работает процессор `attributes/pii`: он удаляет из каждого спана атрибуты с именами из `pii.SensitiveKeys` — одно выражение `(?i)(^|\.)(…)$`, которое тест `pkg/pii` держит равным списку (MEC-PII). Решение, сохранять ли трейс, принимает OpenTelemetry Collector после его завершения (tail sampling). Решить это в самом сервисе нельзя: в начале запроса ещё неизвестно, будет ли ошибка.
- Три политики: все трейсы с ошибкой, все трейсы медленнее порога, по умолчанию 500 мс, и заданная доля остальных, для начала 10%. Политики объединяются по «или»: трейс сохраняется, если за него проголосовала хотя бы одна.
- Все спаны одного трейса должны прийти в один экземпляр Collector. В MVP он один; при масштабировании перед ним ставится слой с балансировкой по `trace_id`.
- Хвост трейса ставки асинхронный: спаны relay и потребителей приходят после ответа клиенту. Окно ожидания решения `decision_wait` (по умолчанию 30 с) должно быть больше обычной задержки конвейера, иначе хвост трейса теряется.
- Метрики считаются по всем запросам до выборки, графики выборкой не искажаются.
- Второй конвейер, `traces/canary`, берёт все спаны без выборки, через тот же `attributes/pii`, и экспортом `file/canary` пишет их в `load/reports/spans/spans.json`: JSON со сжатием zstd, не больше десяти файлов по 100 МБ. Их читает канарейка `make load` (MEC-PII, DEC-100143).
- Логи не прореживаются. В строке уровня error, написанной при обработке запроса, есть `trace_id`, и выборка такой трейс не отбрасывает; доставка спанов гарантии не даёт.

## Метрики

| Группа | Метрики |
| --- | --- |
| Приём ставок | `bets_total{result}`, `bet_rejections_total{reason}`, `bet_placement_duration_seconds`, `idempotency_replays_total` |
| Деньги | `ledger_tx_total{kind}`, `wallet_hold_duration_seconds`, `insufficient_funds_total`, `ledger_invariant_violations`, `ledger_reconcile_last_success_timestamp_seconds` |
| Outbox и Kafka | `outbox_pending_rows`, `outbox_oldest_age_seconds`, lag по consumer group, `inbox_duplicates_total`, `dlq_messages_total{group,topic}`, `projection_lag_seconds{projection}` |
| Расчёт | `settlement_bets_settled_total`, `settlement_bets_left_out_total{reason}` у settlement-service; `settlement_skipped_total{reason}` у wallet-service |
| Фид и линия в памяти | `feed_published_total{topic}`, `line_selections`, `line_stale_updates_total`, `line_late_updates_total`, `line_stale_descriptions_total`, `catalog_synced_timestamp_seconds` |
| BFF | `bff_rate_limited_total`, `bff_rate_limit_failures_total`, `bff_requests_overloaded_total`, `bff_open_requests_overloaded_total`, `bff_open_wallet_overloaded_total`, `bff_requests_in_flight`, `bff_ip_rate_limited_total`, `bff_ip_rate_limit_failures_total`, `bff_signin_locked_total`, `bff_signin_lockout_failures_total`, `bff_redis_pool_in_use_connections`, `bff_redis_pool_max_connections`, `bff_redis_pool_timeouts_total`, `bff_redis_pool_waits_total`, `bff_redis_pool_wait_seconds_total`, `bff_jwks_loaded_timestamp_seconds`, `bff_jwks_refresh_failures_total`, `bff_keycloak_connection_wait_seconds` |
| realtime-service | `realtime_connections{kind}`, `realtime_closes_total{code}`, `realtime_handshakes_refused_total{status}`, `realtime_messages_skipped_total{topic,reason}`; копия линии — `line_selections`, `projection_lag_seconds{projection="line"}` |
| Рантайм и база | Горутины, паузы GC, heap; пул pgx: `db_pool_acquired_connections{pool}`, `db_pool_max_connections{pool}`, `db_pool_acquires_total{pool}`, `db_pool_acquire_waits_total{pool}`, `db_pool_acquire_wait_seconds_total{pool}`; длительность запросов |

В метках метрик нет `player_id` и `bet_id`: высокая кардинальность положит Prometheus. Идентификаторы живут в трейсах и логах.

`/metrics` каждый сервис отдаёт без сжатия, что бы ни принимал опрос (`pkg/obs`, RM-0010): опросы локальные, а gzip опроса, около 1,5 МиБ, был самым большим всплеском кучи маленького сервиса.

`bets_total{result}`: `result` — `accepted` или код отказа, как его называет контракт (`PLACE_BET_REJECTION_CODE_…`); повтор запроса по ключу второй раз не считается. Из метрик приёма RM-0005 построил только её, и отказы считает она же, меткой. `bet_rejections_total{reason}`, `bet_placement_duration_seconds` и `idempotency_replays_total` пока не построены.

`ledger_invariant_violations` — сумма трёх счётчиков сверки ledger, без меток: значение последнего прохода, дошедшего до конца. Одна эта метрика не отличает «нарушений нет» от «сверка не идёт», поэтому рядом стоит `ledger_reconcile_last_success_timestamp_seconds`: проход, который упал или не уложился в срок, не меняет ни одной из двух, и время перестаёт расти (MEC-LEDGER, DEC-100062). Занятость пула — отношение `db_pool_acquired_connections` к `db_pool_max_connections` (DEC-100081), для каждого пула отдельно: метка `pool` у wallet-service — `requests` для запросов, `worker` для фона и `settlement` для расчётов (DEC-100137), у settlement-service — `settlement`, у player-service — `player`.

Голодание пула — ожидание соединения, а не доля занятых: пул, каждый цикл которого держит своё соединение, бывает полон в момент замера и никого не держит в ожидании (DEC-100139). `db_pool_acquires_total{pool}` — все захваты, `db_pool_acquire_waits_total{pool}` — те из них, что ждали, `db_pool_acquire_wait_seconds_total{pool}` — сколько они ждали всего; все три читаются из статистики pgxpool при каждом опросе, у wallet-service, settlement-service и player-service.

`dlq_messages_total{group,topic}`: `group` — потребитель, `topic` — топик, откуда пришло сообщение. Метрика одна, с одним именем и одной подсказкой у всех читателей, поэтому `DeadLetters` покрывает каждого. Метки `group` сейчас шесть: `line` у line-service; `wallet-line`, `wallet-player` и `wallet-settlement` у читателей wallet-service; `settlement-results` и `settlement-bets` у settlement-service. `feed.results.dlq` пишут две группы, и метка `group` их различает. Выдержка судит каждую группу отдельно, бюджетом 0, и в отчёте называет группу, которая отправила сообщение (PRA-STAB-SOAK).

Метрики фида и линии в памяти (RM-0006, MEC-LINE):

- `feed_published_total{topic}` у feed-simulator — сообщения фида, которые подтвердили брокеры, по топику. Все три серии, `feed.odds`, `feed.results` и `feed.events`, есть с первой секунды: топик, куда ещё ничего не записано, показывает ноль, а не пропадает.
- `line_selections` — исходы в памяти: у line-service линия (MEC-LINE), у wallet-service и realtime-service — их копии линии. Её ограничивают tombstone-записи, выдержка судит её пик (PRA-STAB-SOAK).
- `line_stale_updates_total` — обновления фида, которые ничего не изменили: не новее того, что у исхода в линии, или для закрытого рынка. Повторы и устаревшие версии сценария растят её штатно.
- `line_late_updates_total` — обновления, которые отвергла защита по возрасту (MEC-LINE). Это отдельный счётчик: его рост значит, что line-service отстал от фида или простоял дольше паузы.
- `line_stale_descriptions_total` — описания матчей из `feed.events` не новее тех, что в линии (RM-100001); повтор после сбоя растит её штатно.
- `catalog_synced_timestamp_seconds` — когда каталог в Redis последний раз оказался или стал в ладу с линией, время Unix. Синхронизация, которая упала или не уложилась в срок, её не меняет, и время перестаёт расти: возраст каталога — текущее время минус эта метрика, как у сверки ledger. Худший возраст за прогон судит выдержка (PRA-STAB-SOAK).

Метрики BFF (RM-0007, MEC-BFF):

- `bff_rate_limited_total` — запросы с ответом 429: игрок превысил свой лимит в секунду.
- `bff_rate_limit_failures_total` — запросы, которые лимит пропустил несосчитанными, потому что Redis не ответил; запрос, брошенный самим клиентом, сюда не входит. `bff_redis_pool_timeouts_total` — сколько раз запрос ждал соединения пула Redis весь срок ожидания, половину `BFF_REDIS_TIMEOUT`, и не получил его; счётчик берётся из статистики пула клиента. В обоих случаях лимит открыт, а больше этого ничто не показывает. Выдержка судит оба счётчика бюджетом 0 (PRA-STAB-SOAK).
- `bff_requests_overloaded_total` — запросы с ответом 503 сверх `BFF_MAX_IN_FLIGHT`; `bff_open_requests_overloaded_total` — то же у маршрутов без токена сверх `BFF_OPEN_MAX_IN_FLIGHT` (RM-0010); `bff_open_wallet_overloaded_total` — запросы маршрутов без токена с ответом 503, потому что `BFF_OPEN_WALLET_MAX_IN_FLIGHT` из них уже вызывали wallet-service (RM-100001, DEC-100172).
- `bff_requests_in_flight` — запросы в обработке: занятые места обоих пределов, `BFF_MAX_IN_FLIGHT` и `BFF_OPEN_MAX_IN_FLIGHT`. Выдержка вычитает его из горутин BFF, прежде чем судить их наклон (DEC-100152, PRA-STAB-SOAK).
- `bff_ip_rate_limited_total` — запросы маршрутов без токена с ответом 429: адрес превысил свой лимит в секунду; `bff_ip_rate_limit_failures_total` — такие запросы, пропущенные несосчитанными, потому что Redis не ответил.
- `bff_signin_locked_total` — входы, отвергнутые блокировкой без обращения к realm; `bff_signin_lockout_failures_total` — неверные пароли, не прочитанные или не записанные из-за Redis: тогда никто не заблокирован.
- Занятость пула Redis — отношение `bff_redis_pool_in_use_connections` к `bff_redis_pool_max_connections`, как у пулов pgx. `bff_redis_pool_waits_total` и `bff_redis_pool_wait_seconds_total` — обращения, дождавшиеся соединения пула, и время их ожидания; по нему выдержка судит пул (PRA-STAB-SOAK).
- `bff_jwks_loaded_timestamp_seconds` — когда ключи realm последний раз прочитаны, время Unix; `bff_jwks_refresh_failures_total` — неудачные обновления ключей, после которых в ходу остались прежние.
- `bff_keycloak_connection_wait_seconds` — гистограмма: сколько вызов клиента realm ждал соединения — простаивающего, освободившегося из двух (MEC-BFF) или нового, вместе с его открытием; вызов, так и не получивший соединения, считается до отказа; чтение ключей realm в неё не входит. Ожидание входит в срок вызова, `BFF_KEYCLOAK_TIMEOUT`, 750 мс, и корзины, от 1 мс до 2,5 с, держат 0,75 с: ожидание около срока значит очередь к двум соединениям, короткое при отказах по сроку — медленный Keycloak. Её p99 и худшее за нагрузку отчёт выдержки показывает без бюджета, рядом с `bff_open_requests_overloaded_total` (PRA-STAB-SOAK).

Метрики realtime-service (RM-0008, MEC-REALTIME):

- `realtime_connections{kind}` — открытые соединения экземпляра: гостей, `guest`, и игроков, `player` (RM-100001, DEC-100172). Когда клиенты прогона ушли, выдержка ждёт нуля их суммы.
- `realtime_closes_total{code}` — закончившиеся соединения: по коду закрытия сервисом (`1000`, `1001`, `1008`, `1013`), `client` и `lost` (MEC-REALTIME).
- `realtime_handshakes_refused_total{status}` — рукопожатия, отвергнутые до апгрейда: `401` — билет, `403` — источник, `503` — экземпляр ещё не готов (MEC-REALTIME), полон, места гостей заняты или экземпляр останавливается.
- `realtime_messages_skipped_total{topic,reason}` — сообщения Kafka, пропущенные как негодные, с причиной `no_event_type`, `undecodable` или `invalid`. DLQ у realtime-service нет (MEC-KAFKA), и этот счётчик стоит у него вместо `dlq_messages_total`; выдержка судит его бюджетом 0.
- `line_selections` и `projection_lag_seconds{projection="line"}` — размер и отставание его копии линии, как у wallet-service; `watchdog_stalls_total{loop}` — его циклы `realtime-restore`, `realtime-hub` и `realtime-events` (PRA-STAB-WATCHDOG).

Метрики расчёта (RM-0009, MEC-SETTLEMENT):

- `settlement_bets_settled_total` у settlement-service — записанные `BetSettled`: заданиями результатов и обработчиком поздней ставки.
- `settlement_bets_left_out_total{reason}` у settlement-service — ставки, которые версия результата оставила без расчёта, причина `overflow`; серия есть с нуля (DEC-100138, MEC-SETTLEMENT).
- `settlement_skipped_total{reason}` у wallet-service — расчёты, которые не применены и денег не двинули: `voided`, `manual` или `stale` (MEC-SETTLEMENT); на `manual` алерта нет (DEC-100168).
- `kafka_consumer_lag`, `dlq_messages_total` и `inbox_duplicates_total{consumer}` групп `settlement-results`, `settlement-bets` и `wallet-settlement`; outbox settlement-service — `outbox_pending_rows` и `outbox_oldest_age_seconds`; `watchdog_stalls_total{loop}` — его циклы `kafka-consumer`, `outbox-relay`, `outbox-cleanup` и `settlement-batch` (PRA-STAB-WATCHDOG).

Метрики player-service (RM-0010, MEC-PII): пул — `db_pool_*{pool="player"}`; outbox — `outbox_pending_rows` и `outbox_oldest_age_seconds`; `watchdog_stalls_total{loop}` — его циклы `outbox-relay` и `outbox-cleanup` (PRA-STAB-WATCHDOG). Своих бизнес-метрик у него нет: регистрации, задержку `/me` и входа и судьбу событий игрока меряет выдержка (PRA-STAB-SOAK).

Задержку расчёта — от версии результата в `feed.results` до её `BetSettlementApplied` — и задержку дельты линии до клиента меряет выдержка (PRA-STAB-SOAK); метрик у них нет.

## Дашборды

Пять дашбордов — файлы `infra/dashboards/*.json` с постоянными UID, названия английские:

1. `pocketbook-bets` — путь ставки: `POST /bets` по статусам, отказы по причинам, p50, p95 и p99, burn rate, пределы BFF.
2. `pocketbook-money` — деньги: инварианты ledger и возраст сверки, холды, расчёты. Холды показаны принятыми ставками, `bets_total{result="accepted"}`: `ledger_tx_total{kind}` и `wallet_hold_duration_seconds` пока не построены, проводок по видам на дашборде нет.
3. `pocketbook-events` — конвейер событий: outbox, lag, дубли, DLQ, отставание проекций.
4. `pocketbook-line` — линия, realtime и сайт: копии линии, фид, соединения realtime-service, страницы и 5xx сайта, возраст каталогов (DEC-100207).
5. `pocketbook-runtime` — сервис изнутри: `up`, перезапуски, память и CPU против лимитов, рантайм Go и Node, пулы, PostgreSQL.

Третий слой кладёт каждый файл в ConfigMap, sidecar Grafana загружает их в папку Pocketbook только для чтения: дашборд меняют правкой файла и `make infra-up`.

## Алерты

Правила — `infra/alerts/rules.yaml`, третий слой загружает его как PrometheusRule. Имена и тексты английские (RULE-ENGLISH-IN-CODE), пороги стартовые: итоговые подбираются по нагрузочным тестам.

| Алерт | Условие | `for` | Уровень |
| --- | --- | --- | --- |
| `LedgerInvariantViolated` | `ledger_invariant_violations > 0` | — | critical |
| `LedgerReconcileStale` | сверка не завершалась 3 мин (DEC-100062) | 2m | critical |
| `BetErrorBudgetBurn` | 5xx `POST /bets` больше 14,4 × 0,1% и за час, и за 5 мин; SLO — 99,9% за 30 дней | — | critical |
| `SlowBetPlacement` | p99 `POST /bets` выше 200 мс | 10m | warning |
| `OutboxNotPublishing` | `outbox_oldest_age_seconds > 30` | 2m | critical |
| `DeadLetters` | прирост `dlq_messages_total` за 5 мин или новая серия | — | critical |
| `ConsumerLagGrowing` | lag группы выше, чем минуту назад | 5m | warning |
| `LineProjectionLagging` | копия линии wallet-service отстаёт больше 10 с | 1m | warning |
| `RealtimeSkippingMessages` | прирост `realtime_messages_skipped_total` за 5 мин или новая серия | — | critical |
| `ServiceDown` | `up == 0` или цели нет | 1m | critical у шести сервисов ядра, warning у realtime-service и сайта |
| `WebProxyDown` | у `web-proxy` нет готовой реплики | 1m | critical |
| `ConnectionPoolWaiting` | за 5 мин среднее ожидание захвата выше 0,25 мс и всё ожидание больше 1 с (DEC-100139) | — | warning |
| `WatchdogStall` | сторож Go-сервиса или сайта поймал зависание | — | critical |
| `MemoryGrowing` | память контейнера растёт быстрее 1 МиБ в минуту | — | warning |
| `GoroutinesGrowing` | горутины растут быстрее одной в минуту | — | warning |
| `ContainerNearMemoryLimit` | RSS выше 90% лимита | 5m | warning |
| `ContainerRestarted` | перезапуск за 5 мин или OOMKilled | — | critical |
| `SiteServerErrors` | доля 5xx страниц сайта выше 5% | 2m | warning |

`ServiceDown` срабатывает и без цели: удалённый под уносит её, и `up` пропадает, а не становится 0, а у сервиса без реплик `up` нет вовсе. У `web-proxy` нет `/metrics` и `up`, поэтому `WebProxyDown` читает kube-state-metrics; без прокси не сработает ни один алерт запросов. `MemoryGrowing` и `GoroutinesGrowing` берут наклон минимумов пятиминутных окон за 30 мин у процесса старше 40 мин, горутины — за вычетом запросов BFF в работе и двух на соединение realtime-service. Это сигнал: в PromQL есть только наклон наименьших квадратов, утечку судит выдержка (PRA-STAB-SOAK).

У алерта есть `severity`, `summary`, `runbook_url` на страницу `runbooks/<алерт>.md` в корне репозитория (по-английски) и `dashboard`, UID дашборда, который открыть первым. `make lint` гонит `promtool test rules`: каждый алерт где-то срабатывает и где-то молчит; Go-тест `pkg/standtest` сверяет уровни, runbooks и UID с файлами.

Alertmanager ведёт алерт по `severity`: `critical` — через 10 с и повтором каждый час, `warning` — повтором раз в 12 ч. Получатель — Telegram, если `.env` задаёт `TELEGRAM_BOT_TOKEN` и `TELEGRAM_CHAT_ID` (токен — файлом из Secret), иначе `null`: алерты читают из API Alertmanager. Алерт без `severity` уходит в `null`.

`infra/check.sh` проверяет через API: пять дашбордов в папке Pocketbook, все правила со здоровьем `ok`, Prometheus видит Alertmanager, тестовый алерт `StandCheck` без `severity` принят и ушёл в `null`.
