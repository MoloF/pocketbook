---
id: PRA-ENG-SOAK-BUDGETS
rev: 6
class: canon
tier: 2
title: "Разработка: бюджеты выдержки"
owner: molof
reviewed: 2026-12-11
scope: [practices]
disciplines: [engineering]
---

# Разработка: бюджеты выдержки

Числа, которыми выдержка судит стенд; как она идёт и что измеряет, сказано в PRA-STAB-SOAK и PRA-ENG-SOAK-SCENARIO. Профили и их бюджеты лежат в `load/healthz.budgets.json`. Профиль задаёт частоты — `rate`, `bet_rate`, `read_rate`, `feed_rate`, `player_rate`, а с RM-100001 и `site_rate`, страниц сайта в секунду через прокси, — длительность, долю правки результатов и с RM-100001 ещё `e2e` — тесты веб-слоя дочерним процессом прогона — и `event_lifetime` — срок матча фида, без него 120 с, — а с DEC-100215 и `site_warmup` — срок, за который k6 до нагрузки прогревает сервер сайта его страницами на частоте `site_rate` (MEC-WEB-SOAK). До запуска отвергается профиль soak без любого бюджета своей таблицы, профиль soak-ci — без любого бюджета той же таблицы, кроме бюджетов сервера сайта и `web-proxy`, и профиль без единого бюджета; бюджет ставок в профиле без `bet_rate`, бюджет цепочки линии без `feed_rate`, бюджет сервера сайта, `site_rate` и `e2e` без ставок, а бюджет страниц сайта без `site_rate`; отвергается и `site_warmup` отрицательный, без `site_rate`, в профиле soak-ci и в demo. Превышение любого бюджета завершает прогон ненулевым кодом. Какой этап ввёл какой бюджет, числа прогонов и их причины записаны в README, раздел «Soak numbers».

Цепочка работает и во время прогрева сайта, и входит ли он в число, зависит от того, откуда число считается (DEC-100218). От старта нагрузки — пробы, а с ними наклоны, пики, худшие значения в пробе и ожидания пулов как разность последней пробы и первой; страницы сайта и их TTFB; задержка линии, по обновлениям `feed.odds` за время нагрузки; задержка дельт realtime-service, по состояниям `line.odds` с начала нагрузки, и после её конца тоже: более ранние отчёт считает отдельно, `deltas_before_load`, и не судит; задержка цикла событий сайта. От старта процесса или цепочки, с прогревом, — счётчики, которые бюджет берёт наибольшим значением в пробах: срабатывания сторожей всех процессов, `site_watchdog_stalls` тоже, отказы лимита и тайм-ауты пула Redis BFF; нарушения `seq` и неожиданные закрытия realtime-service, которые его клиенты считают со своего старта; потерянные обновления линии; прирост `used_memory` Redis и ключи, оставшиеся в конце, — от того, что Redis держал на старте цепочки.

## Как ставятся числа {#PRA-BUDGETS-RULE rev=11}

Бюджет — худшее, что намерено, умноженное на 2–3 (DEC-100104, DEC-100119). Нули стоят у потерь, регрессий, расхождений, открытого лимита и пропущенных сообщений, доля частоты — 0.95, наклоны памяти, кучи Go и горутин — 1 у каждого процесса; наклон памяти процесса Go считается за вычетом запаса рантайма — свободной кучи, не отданной системе, и стеков горутин (DEC-100217), наклон горутин — по их огибающей из трёх последних проб, у BFF — за вычетом запросов в обработке, у realtime-service — двух горутин на соединение (PRA-STAB-SOAK, DEC-100152, PR-100596).

По каким прогонам поставлены числа каждого этапа и почему некоторые из них стоят не по этому правилу, записано в PRA-ENG-SOAK-NUMBERS.

Что память линии ограничена, доказывает не пик исходов, а пустая линия в конце прогона (PRA-STAB-SOAK).

## Профиль soak {#PRA-BUDGETS-SOAK rev=15}

У профиля soak сто двадцать два бюджета; он идёт 5 минут на 100 запросах/с, 50 ставках/с, 20 чтениях/с, 100 обновлениях фида/с, 1 состоянии игрока/с и, с RM-100001, 20 страницах сайта/с. Перед нагрузкой k6 3 мин спрашивает страницы сайта на той же частоте — прогрев, `site_warmup` (DEC-100215, MEC-WEB-SOAK). Бюджеты сервера сайта и `web-proxy` судит выдержка на ноутбуке: выдержка CI идёт профилем soak-ci с `SITE=off`, без сайта (PRA-BUDGETS-SOAK-CI), и их не судит, а профиль soak всё равно задаёт их все (DEC-100188). С RM-0009 фид правит 5% результатов (`result_correction_share` 0.05, MEC-LINE). С RM-100001 рядом с игроками realtime-service весь прогон читают двадцать гостей бренда прогона: билет `POST /realtime/guest-ticket` без игрока, подписка на `live`.

| Бюджет | Значение | О чём |
| --- | --- | --- |
| `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`, `latency_worst_ms` | 5, 20, 50, 1000 | Задержка запроса, мс, не больше: со ставками — каталога через BFF |
| `errors`, `hangs` | 0, 0 | Запросы с ответом не 200 и запросы без ответа; 404 события, ушедшего из каталога, и 503 входа или обновления, повтор которого прошёл, — не ошибки |
| `memory_slope_mib_per_min`, `heap_slope_mib_per_min`, `memory_peak_mib` | 1, 1, 200 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти wallet-service, не больше |
| `goroutines_slope_per_min`, `goroutines_peak` | 1, 400 | Наклон и пик числа горутин wallet-service, не больше |
| `rate_share` | 0.95 | Доля целевой частоты запросов, не меньше |
| `ledger_invariant_violations` | 0 | Наибольшее по пробам значение метрики сервиса |
| `reconcile_age_worst_s` | 15 | Возраст последней успешной сверки в пробе, с, не больше: так измеряется «сверка идёт» |
| `pool_in_use_share` | 0.9 | Доля занятых соединений пула в пробе, не больше; для каждого пула отдельно — запросов и расчётов wallet-service и пула settlement-service. Пул фона wallet-service, пул player-service и пул Redis BFF долей не судятся: их доля остаётся в отчёте наблюдением, а судит их ожидание (DEC-100139, карточка C-0027) |
| `worker_pool_acquire_wait_s` | 1 | Сколько захваты соединения пула фона wallet-service ждали за прогон, с, не больше: `db_pool_acquire_wait_seconds_total` последней пробы минус первой (DEC-100139) |
| `watchdog_stalls` | 0 | Срабатывания сторожей семи процессов — wallet-service, line-service, feed-simulator, BFF, realtime-service, settlement-service и player-service, — все циклы вместе |
| `dlq_messages` | 0 | Сообщения, ушедшие в DLQ, для каждой группы потребителей отдельно: `wallet-line`, `wallet-player`, `wallet-settlement`, `line`, `settlement-results`, `settlement-bets`; отчёт называет группу |
| `outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события в пробе, с, не больше |
| `consumer_lag_worst` | 100 | Отставание потребителя `player.events` в пробе, сообщений по всем партициям, не больше |
| `projection_lag_worst_s` | 5 | Отставание копии линии wallet-service от `line.odds` в пробе, с, не больше: `projection_lag_seconds` |
| `bet_latency_p50_ms`, `bet_latency_p95_ms`, `bet_latency_p99_ms`, `bet_latency_worst_ms` | 20, 50, 100, 2000 | Задержка `POST /bets` через BFF, мс, не больше |
| `bet_errors` | 0 | Ставки, чтения, пополнения, вызовы `/me`, входы и обновления токенов с ответом не из сценария |
| `bet_rate_share` | 0.95 | Доля целевой частоты ставок, не меньше |
| `idempotency_violations` | 0 | Ключи с двумя ответами или не с одной ставкой, одним холдом и одним ключом в базе |
| `events_lost`, `events_duplicate_effects` | 0, 0 | Потерянные события ставок и балансов и вторые эффекты |
| `event_latency_p50_ms`, `event_latency_p99_ms` | 150, 500 | Задержка `BetAccepted` от ответа на `POST /bets` до чтения программой, мс, не больше |
| `rate_limited_unexpected` | 0 | Ответы 429 кому-либо, кроме шумного игрока; возврат или ручной расчёт сотрудника — только когда 429 получила последняя из четырёх попыток |
| `bff_memory_slope_mib_per_min`, `bff_heap_slope_mib_per_min`, `bff_memory_peak_mib` | 1, 1, 150 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти BFF, не больше |
| `bff_goroutines_slope_per_min`, `bff_goroutines_peak` | 1, 300 | Наклон и пик числа горутин BFF, не больше |
| `bff_rate_limit_failures`, `bff_redis_pool_timeouts` | 0, 0 | Запросы, которые лимит BFF пропустил несосчитанными: Redis не ответил или соединения пула не нашлось в срок. Наибольшее значение счётчика в пробах: BFF стартует с прогоном |
| `bff_redis_pool_wait_s` | 1 | Сколько обращения BFF к Redis, дождавшиеся соединения пула, ждали за прогон, с, не больше: `bff_redis_pool_wait_seconds_total` последней пробы минус первой. Ожидание до срока пула считает `bff_redis_pool_timeouts` |
| `pgbouncer_wait_worst_ms` | 100 | Самое долгое ожидание серверного соединения клиентом PgBouncer в пробе, мс, не больше; для каждого пула отдельно |
| `pgbouncer_wait_per_xact_ms` | 5 | Ожидание серверного соединения на одну транзакцию за прогон, мс, не больше; для каждого пула отдельно |
| `feed_rate_share` | 0.95 | Доля целевой частоты фида, не меньше |
| `line_latency_p50_ms`, `line_latency_p99_ms` | 3, 9 | Задержка линии от записи `OddsReceived` новой версии до записи первого `LineUpdated` с ней, мс, не больше |
| `line_updates_lost` | 0 | Новые версии фида без `LineUpdated` за 30 с, кроме оправданных закрытием рынка и ещё не истёкших |
| `line_version_regressions` | 0 | Состояния линии не новее предыдущего состояния исхода |
| `line_consumer_lag_worst` | 15 | Отставание группы `line` от фида в пробе, сообщений по всем партициям, не больше |
| `line_selections_peak` | 1500 | Пик исходов в памяти, у line-service, wallet-service и realtime-service отдельно, не больше |
| `line_restore_worst_s` | 1 | Восстановление линии на старте, с, не больше: line-service — с описаниями из `feed.events` — и realtime-service — до первого 200 на `/healthz`, wallet-service — до `SERVING` |
| `catalog_age_worst_s` | 3 | Возраст последней синхронизации каталога в пробе, с, по `catalog_synced_timestamp_seconds`, не больше |
| `catalog_mismatches` | 0 | Расхождения каталога в Redis с линией в конце прогона: событие, рынок, статус или набор исходов |
| `redis_used_memory_growth_mib` | 2.0 | Прирост `used_memory` общего Redis за прогон, МиБ, не больше: наибольшее значение в пробе минус значение на старте цепочки; прогрев сайта входит (DEC-100218) |
| `line_names_keys_end` | 40 | Ключи вне каталога, которые прогон оставил в Redis, когда линия опустела, сверх одного на каждый исход и каждый матч прогона: названия для истории (DEC-100174) и ещё живые счётчики BFF; не больше. Считает живые ключи `SCAN` пользователем `admin` в контейнере Redis (MEC-INFRA-REDIS) |
| `line_names_missing` | 0 | Исходы прогона, которых `GET /catalog/selections` BFF в конце не назвал или назвал с чужим матчем, и матчи прогона без названия; спрашивается по 100 id без токена, не спрошенные считаются все |
| `line_memory_slope_mib_per_min`, `line_heap_slope_mib_per_min`, `line_memory_peak_mib` | 1, 1, 100 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти line-service, не больше |
| `line_goroutines_slope_per_min`, `line_goroutines_peak` | 1, 400 | Наклон и пик числа горутин line-service, не больше |
| `feed_memory_slope_mib_per_min`, `feed_heap_slope_mib_per_min`, `feed_memory_peak_mib` | 1, 1, 80 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти feed-simulator, не больше |
| `feed_goroutines_slope_per_min`, `feed_goroutines_peak` | 1, 40 | Наклон и пик числа горутин feed-simulator, не больше |
| `realtime_memory_slope_mib_per_min`, `realtime_heap_slope_mib_per_min`, `realtime_memory_peak_mib` | 1, 1, 100 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти realtime-service, не больше |
| `realtime_goroutines_slope_per_min`, `realtime_goroutines_peak` | 1, 600 | Наклон и пик числа горутин realtime-service, не больше |
| `realtime_goroutines_end_excess` | 4 | На сколько горутин у сервиса больше, чем до первого клиента, когда клиенты прогона ушли, не больше |
| `realtime_connections_end` | 0 | `realtime_connections` гостей и игроков вместе, когда клиенты прогона ушли |
| `realtime_delta_latency_p50_ms`, `realtime_delta_latency_p99_ms` | 5, 15 | Задержка дельты от времени Kafka у `LineUpdated` с той же версией исхода до клиента, по состояниям `line.odds` с начала нагрузки, мс, не больше |
| `realtime_event_latency_p99_ms` | 300 | Задержка личного события ставки от ответа на `POST /bets` до соединения игрока, мс, не больше |
| `realtime_events_missed` | 0 | События принятых ставок, не дошедшие до игрока, у которого было соединение в течение 5 с после ставки |
| `realtime_seq_violations` | 0 | Сообщения клиентам прогона не по протоколу: дельта до снимка или с `seq` не больше прежнего, второй снимок, сообщение топика без подписки, `error`, не JSON |
| `realtime_unexpected_closes` | 0 | Соединения клиентов прогона, закрытые не по их просьбе, не в конце сессии и не на остановке, и подключения, которые не удались |
| `realtime_guest_personal_events` | 0 | Личные события, пришедшие двадцати гостям прогона, пока игроки их бренда ставят (DEC-100172) |
| `realtime_messages_skipped` | 0 | Наибольшее по пробам значение `realtime_messages_skipped_total`, все топики и причины вместе |
| `realtime_projection_lag_worst_s` | 5 | Отставание копии линии realtime-service в пробе, с, не больше: `projection_lag_seconds` |
| `realtime_shutdown_worst_s` | 1 | Остановка с 20 подключёнными клиентами, от SIGTERM до выхода процесса, с, не больше |
| `settlement_memory_slope_mib_per_min`, `settlement_heap_slope_mib_per_min`, `settlement_memory_peak_mib` | 1, 1, 100 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти settlement-service, не больше |
| `settlement_goroutines_slope_per_min`, `settlement_goroutines_peak` | 1, 300 | Наклон и пик числа горутин settlement-service, не больше |
| `settlement_latency_p50_ms`, `settlement_latency_p99_ms` | 750, 8000 | Задержка расчёта от времени Kafka у версии результата в `feed.results` до `BetSettlementApplied` этой версии, мс, не больше |
| `settlement_unsettled_end` | 0 | Ставки прогона, которые через 30 с после закрытия рынков не рассчитаны по последней версии результата своего исхода и не возвращены, а рассчитанные вручную — без защёлки и исхода руки |
| `settlement_money_mismatches` | 0 | Ставки, у которых проведённое на `cash` и `debt` игрока или выплата в строке ставки не равны цели: выплате применённой версии, у возвращённой — сумме ставки, у рассчитанной вручную — выплате руки |
| `settlement_stale_applied` | 0 | `BetSettlementApplied` версии не новее уже применённой к той же ставке |
| `settlement_outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события settlement-service в пробе, с, не больше |
| `settlement_consumer_lag_worst` | 150 | Отставание каждой группы расчёта в пробе — `settlement-results`, `settlement-bets`, `wallet-settlement`, — сообщений по всем партициям, не больше |
| `player_memory_slope_mib_per_min`, `player_heap_slope_mib_per_min`, `player_memory_peak_mib` | 1, 1, 100 | Наклон памяти за вычетом запаса рантайма Go, наклон кучи Go и пик памяти player-service, не больше |
| `player_goroutines_slope_per_min`, `player_goroutines_peak` | 1, 300 | Наклон и пик числа горутин player-service, не больше |
| `player_latency_p99_ms` | 200 | Задержка вызова `/me` от начала запроса до ответа BFF, все маршруты вместе, мс, не больше |
| `signin_latency_p99_ms` | 1000 | Задержка `POST /signin`, входа по почте через BFF, от начала запроса до ответа, мс, не больше |
| `player_outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события player-service в пробе, с, не больше |
| `player_pool_acquire_wait_s` | 1 | Сколько захваты соединения пула player-service ждали за прогон, с, не больше, как у пула фона wallet-service (DEC-100139) |
| `player_events_lost` | 0 | Версии игроков, которые вызовы прогона породили, — регистрация, смена лимита, удаление, — не дошедшие до `player.events` |
| `player_projection_mismatches` | 0 | Игроки прогона, которых проекция wallet-service в конце держит с другой версией, лимитом или признаком удаления |
| `player_signup_retries`, `player_erase_retries` | 3, 3 | Повторы `POST /signup` и `DELETE /me` после ответа 503 за прогон, не больше |
| `signin_retries`, `refresh_retries` | 3, 3 | Повторы `POST /signin` и `POST /token/refresh` после ответа 503 за прогон, программы и k6 вместе, не больше |
| `pii_canary_hits` | 0 | Места, где канарейка нашла маркер персональных данных прогона: логи, спаны, Kafka, таблицы, база и лог Keycloak (MEC-PII) |
| `site_ttfb_p50_ms`, `site_ttfb_p95_ms`, `site_ttfb_p99_ms` | 25, 75, 175 | Время до первого байта страницы сайта через прокси по k6, мс, не больше |
| `site_5xx_share` | 0 | Доля страниц сайта, на которые k6 получил 5xx или не получил ответа |
| `site_memory_slope_mib_per_min`, `site_heap_slope_mib_per_min`, `site_memory_peak_mib` | 1, 1, 500 | Наклон памяти процесса, наклон живой кучи V8 — сразу после большой сборки — и пик памяти сервера сайта, не больше; наклоны — за последние две трети нагрузки, после прогрева. Наклон живой кучи судится не меньше чем по 10 её свежим чтениям в последних двух третях нагрузки; меньше — провал, как при нехватке чтений памяти: остановившийся датчик иначе прошёл бы с наклоном 0 |
| `site_loop_delay_p99_ms`, `site_loop_delay_worst_ms` | 100, 700 | Задержка цикла событий сайта за прогон, мс, не больше: границы корзин гистограммы, в которые вошли 99% опозданий и все, но не больше наибольшего опоздания с начала (MEC-WEB) |
| `site_watchdog_stalls` | 0 | Срабатывания сторожа сервера сайта с его старта, прогрев тоже (MEC-WEB) |
| `proxy_memory_slope_mib_per_min` | 1 | Наклон памяти контейнера `web-proxy` по `docker stats`, не больше |

## Профиль soak-ci {#PRA-BUDGETS-SOAK-CI rev=8}

Выдержка CI идёт своим профилем, soak-ci: `make load PROFILE=soak-ci SITE=off` (выбор владельца 17.12.2026, карточка C-0023). Частоты, длительность и доля правки результатов у него те же, что у soak, но без `site_rate` и `site_warmup`. Бюджетов — сто одиннадцать: бюджеты soak без одиннадцати бюджетов сервера сайта и `web-proxy`. Все они равны бюджетам soak, кроме тринадцати бюджетов задержки и `bff_redis_pool_wait_s`, поставленных по раннерам CI (PRA-ENG-SOAK-NUMBERS), и `redis_used_memory_growth_mib`: в soak он 2.0, поставлен по выдержкам с трёхминутным прогревом сайта (DEC-100218), а soak-ci идёт без сайта и держит прежние 1.5:

| Бюджет | soak | soak-ci |
| --- | --- | --- |
| `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`, `latency_worst_ms` | 5, 20, 50, 1000 | 15, 140, 750, 4500 |
| `bet_latency_p50_ms`, `bet_latency_p95_ms`, `bet_latency_p99_ms`, `bet_latency_worst_ms` | 20, 50, 100, 2000 | 35, 175, 650, 3000 |
| `bff_redis_pool_wait_s` | 1 | 190 |
| `line_latency_p50_ms`, `line_latency_p99_ms` | 3, 9 | 6, 25 |
| `realtime_delta_latency_p50_ms`, `realtime_delta_latency_p99_ms` | 5, 15 | 7.5, 60 |
| `settlement_latency_p99_ms` | 8000 | 12000 |
| `redis_used_memory_growth_mib` | 2.0 | 1.5 |

Тест пакета `load/soak/profile` держит soak-ci таким: та же нагрузка без сайта, бюджетов сайта нет, поставленные по CI не ниже бюджетов soak, рост Redis не выше, остальные равны. Без `SITE=off` профиль отвергается до запуска (PRA-ENG-SOAK-SCENARIO). Ноутбук судит строгий soak.

## Профиль smoke {#PRA-BUDGETS-SMOKE rev=7}

Профиль smoke — 30 с, 20 запросов/с, 10 ставок/с, 4 чтения/с, 20 обновлений фида/с, 1 состояние игрока/с и 10 страниц сайта/с — держит тридцать четыре бюджета: нулевые `errors`, `bet_errors`, `idempotency_violations`, `events_lost`, `events_duplicate_effects`, `ledger_invariant_violations`, `watchdog_stalls`, `dlq_messages`, `line_updates_lost`, `line_version_regressions`, `catalog_mismatches`, `line_names_missing`, `rate_limited_unexpected`, `bff_rate_limit_failures`, `bff_redis_pool_timeouts`, `realtime_events_missed`, `realtime_seq_violations`, `realtime_unexpected_closes`, `realtime_guest_personal_events`, `realtime_messages_skipped`, `settlement_unsettled_end`, `settlement_money_mismatches`, `settlement_stale_applied`, `player_events_lost`, `player_projection_mismatches` и `pii_canary_hits`, `reconcile_age_worst_s` 15, `pgbouncer_wait_worst_ms` 100, `redis_used_memory_growth_mib` 0.5, `line_names_keys_end` 30 и `signin_latency_p99_ms` 1000, а с RM-100001 — нулевые `site_5xx_share` и `site_watchdog_stalls` и `site_loop_delay_worst_ms` 400. Памяти процессов smoke не судит: ADR-001 судит её по прогонам от пяти минут; прирост памяти общего Redis — не наклон, а то, что прогон в нём оставил, и его smoke судит. Фид в нём тоже правит 5% результатов. Ответы сценария, перерасчёт, возвраты и ручные расчёты до и после расчёта он требует так же, как soak (DEC-100086, DEC-100108, DEC-100112, DEC-100140, DEC-100168).

## Профиль e2e {#PRA-BUDGETS-E2E}

Профиль e2e — `make e2e` (MEC-WEB, PRA-ENG-SOAK-SCENARIO) — 30 с лёгкой нагрузки: 1 запрос/с, 1 ставка/с, 1 чтение/с, 5 обновлений фида/с и 1 состояние игрока/с, матч фида — 60 с (`event_lifetime`), рядом тесты веб-слоя (`e2e`); страниц сайта k6 не спрашивает. Он держит семь бюджетов, все нулевые: `bet_errors`, `idempotency_violations`, `ledger_invariant_violations`, `settlement_money_mismatches`, `settlement_stale_applied`, `pii_canary_hits` и `site_watchdog_stalls`. Ответов сценария, перерасчёта, возвратов и ручных расчётов он не требует, зонды realtime-service не судит, а пишет их итог в отчёт: короткий лёгкий прогон до них не доходит. Проваленные или не уложившиеся в срок тесты валят прогон.

## Нагрузка на стенде kind {#PRA-BUDGETS-KIND}

`make kind-load` гонит стенд kind через `web-proxy` профилями `load/kind.budgets.json` — steady, limit, scale и scenario. Профиль без обязательного бюджета или с неизвестным отвергается до запуска; бюджет без измерения — провал.

- В limit и scale `bet_p99_ms`, `bet_errors` и `rate_share` судят каждый шаг и ищут предел, а прогон не валят. Отказы `MARKET_SUSPENDED` шаг не решают: они показаны по шагам, а `refused_share`, 0.05, судится за весь прогон.
- В прогоне из одного шага ставка без ответа после 30 с grace k6 — сбой `bet_cut_off`; для денег она остаётся среди прерванных.
- `working_set_share`, 0.9, судит RSS контейнера против его лимита; рабочий набор показан рядом: в нём кэш страниц, который ядро отдаёт раньше, чем убьёт контейнер. Контейнер без ряда RSS судится по рабочему набору.
- `memory_slope_mib_per_min`, 1, у контейнеров Pocketbook и `stack_memory_slope_mib_per_min`, 2, у стека судят наклон Тейла — Сена по полу рабочего набора: каждая проба последних двух третей нагрузки, не раньше 10-й минуты, опускается до наименьшей за 10 мин до неё. По сырым пробам наклон решала пила: рабочий набор Tempo ходит на ±60 МиБ без тренда — 3.68 и −1.99 МиБ/мин в двух прогонах одной сборки, на полу 0.00 и 0.00.
- `alerts` считает алерт, начавший гореть после старта нагрузки, а горевший до неё — если он горит и в конце: после нагрузки алерты читаются ещё раз.
- Серия приёмочных прогонов начинается с чистого стенда — `make infra-down`, затем `make infra-up`; прогонов — по два на вариант.
