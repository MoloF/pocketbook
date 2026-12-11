---
id: PRA-ENG-SOAK-BUDGETS
class: canon
tier: 2
title: "Разработка: бюджеты выдержки"
owner: molof
reviewed: 2026-12-11
scope: [practices]
disciplines: [engineering]
---

# Разработка: бюджеты выдержки

Числа, которыми выдержка судит стенд; как она идёт и что измеряет, сказано в PRA-STAB-SOAK. Профили и их бюджеты лежат в `load/healthz.budgets.json`. Профиль без любого бюджета своей таблицы отвергается до запуска, как и бюджет ставок в профиле без `bet_rate` и бюджет цепочки линии в профиле без `feed_rate`; превышение любого бюджета завершает прогон ненулевым кодом. Какой этап ввёл какой бюджет, числа прогонов и их причины записаны в README, раздел «Soak numbers».

## Как ставятся числа {#PRA-BUDGETS-RULE rev=2}

Бюджет — худшее, что намерено, умноженное на 2–3 (DEC-100104, DEC-100119). Нули стоят у потерь, регрессий, расхождений, открытого лимита и пропущенных сообщений, доля частоты — 0.95, наклоны памяти и горутин — 1 у каждого процесса.

- Бюджеты ставок, событий и копии линии wallet-service — стартовые числа плана T-0010, с большим запасом.
- Бюджеты цепочки линии — по шести выдержкам на ноутбуке и первой на раннере CI.
- Бюджеты BFF — по двум выдержкам этапа на ноутбуке. Худший пик памяти BFF — 54.6 МиБ, поэтому 100 МиБ плана, меньше удвоенного худшего, стали 150; горутин было до 118, их пик остался 300. Через BFF каталог отвечал за 1.6 мс в медиане и 5.8 мс в p99, `POST /bets` — за 7.1 и 16.2 мс, и бюджеты запросов и ставок остались прежними.
- Бюджеты realtime-service (RM-0008, PR-100256) — по пяти выдержкам этапа на ноутбуке, с округлением вверх до целого; прогон CI 48844024595 в них уложился. Пик горутин поднят с 400 плана до 600 при худшем 243, задержка дельты p50 и p99 снижена с 20 и 100 до 5 и 10 мс при худших 1.45 и 3.01, задержка события ставки p99 — с 500 до 300 мс при худшем 101. Отставание копии линии осталось 5 с, как у wallet-service: ни одна проба отставания не показала.
- Лишних горутин в конце у realtime-service — 2, а не 10 плана. В пяти выдержках, по которым ставились бюджеты, лишней была одна: Prometheus держал соединение к `/metrics` между опросами. С тех пор `/healthz` и `/metrics` закрывают соединение после каждого запроса, и бюджет был 1. Первая приёмочная выдержка с личными событиями от концов партиций (DEC-100132, DEC-100133) кончилась с одной лишней — самим бюджетом, и по этому правилу он стал 2. Соединение, чьи горутины не кончились, оставляет две, и этот бюджет один бы его пропустил; но соединение остаётся в счёте, и `realtime_connections_end`, 0, валит прогон.
- Остановка realtime-service стоит не по этому правилу: 1 с при худшем 0.024. Остановка, которая ждёт неответившего клиента или выхода Kafka из групп, длится 5 с и больше, и 1 с её ловит, а бюджет меньше судил бы планировщик.

Что память линии ограничена, доказывает не пик исходов, а пустая линия в конце прогона (PRA-STAB-SOAK).

## Профиль soak {#PRA-BUDGETS-SOAK rev=2}

У профиля soak семьдесят три бюджета; он идёт 5 минут на 100 запросах/с, 50 ставках/с, 20 чтениях/с, 100 обновлениях фида/с и 1 состоянии игрока/с.

| Бюджет | Значение | О чём |
| --- | --- | --- |
| `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`, `latency_worst_ms` | 5, 20, 50, 1000 | Задержка запроса, мс, не больше: со ставками — каталога через BFF |
| `errors`, `hangs` | 0, 0 | Запросы с ответом не 200 и запросы без ответа; 404 события, ушедшего из каталога, — не ошибка |
| `rss_slope_mib_per_min`, `rss_peak_mib` | 1, 200 | Наклон и пик памяти wallet-service, не больше |
| `goroutines_slope_per_min`, `goroutines_peak` | 1, 400 | Наклон и пик числа горутин wallet-service, не больше |
| `rate_share` | 0.95 | Доля целевой частоты запросов, не меньше |
| `ledger_invariant_violations` | 0 | Наибольшее по пробам значение метрики сервиса |
| `reconcile_age_worst_s` | 15 | Возраст последней успешной сверки в пробе, с, не больше: так измеряется «сверка идёт» |
| `pool_in_use_share` | 0.9 | Доля занятых соединений пула в пробе, не больше; для каждого пула сервиса — запросов и фона — и для пула Redis BFF |
| `watchdog_stalls` | 0 | Срабатывания сторожей пяти процессов — wallet-service, line-service, feed-simulator, BFF и realtime-service, — все циклы вместе |
| `dlq_messages` | 0 | Сообщения, ушедшие в DLQ, для каждой группы потребителей отдельно: `wallet-line`, `wallet-player`, `line`; отчёт называет группу |
| `outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события в пробе, с, не больше |
| `consumer_lag_worst` | 100 | Отставание потребителя `player.events` в пробе, сообщений по всем партициям, не больше |
| `projection_lag_worst_s` | 5 | Отставание копии линии wallet-service от `line.odds` в пробе, с, не больше: `projection_lag_seconds` |
| `bet_latency_p50_ms`, `bet_latency_p95_ms`, `bet_latency_p99_ms`, `bet_latency_worst_ms` | 20, 50, 100, 2000 | Задержка `POST /bets` через BFF, мс, не больше |
| `bet_errors` | 0 | Ставки, чтения и пополнения с ответом не из сценария |
| `bet_rate_share` | 0.95 | Доля целевой частоты ставок, не меньше |
| `idempotency_violations` | 0 | Ключи с двумя ответами или не с одной ставкой, одним холдом и одним ключом в базе |
| `events_lost`, `events_duplicate_effects` | 0, 0 | Потерянные события ставок и балансов и вторые эффекты |
| `event_latency_p50_ms`, `event_latency_p99_ms` | 150, 500 | Задержка `BetAccepted` от ответа на `POST /bets` до чтения программой, мс, не больше |
| `rate_limited_unexpected` | 0 | Ответы 429 кому-либо, кроме шумного игрока |
| `bff_rss_slope_mib_per_min`, `bff_rss_peak_mib` | 1, 150 | Наклон и пик памяти BFF, не больше |
| `bff_goroutines_slope_per_min`, `bff_goroutines_peak` | 1, 300 | Наклон и пик числа горутин BFF, не больше |
| `bff_rate_limit_failures`, `bff_redis_pool_timeouts` | 0, 0 | Запросы, которые лимит BFF пропустил несосчитанными: Redis не ответил или соединения пула не нашлось в срок. Наибольшее значение счётчика в пробах: BFF стартует с прогоном |
| `pgbouncer_wait_worst_ms` | 100 | Самое долгое ожидание серверного соединения клиентом PgBouncer в пробе, мс, не больше; для каждого пула отдельно |
| `pgbouncer_wait_per_xact_ms` | 5 | Ожидание серверного соединения на одну транзакцию за прогон, мс, не больше; для каждого пула отдельно |
| `feed_rate_share` | 0.95 | Доля целевой частоты фида, не меньше |
| `line_latency_p50_ms`, `line_latency_p99_ms` | 3, 9 | Задержка линии от записи `OddsReceived` новой версии до записи первого `LineUpdated` с ней, мс, не больше |
| `line_updates_lost` | 0 | Новые версии фида без `LineUpdated` за 30 с, кроме оправданных закрытием рынка и ещё не истёкших |
| `line_version_regressions` | 0 | Состояния линии не новее предыдущего состояния исхода |
| `line_consumer_lag_worst` | 10 | Отставание группы `line` от фида в пробе, сообщений по всем партициям, не больше |
| `line_selections_peak` | 1500 | Пик исходов в памяти, у line-service, wallet-service и realtime-service отдельно, не больше |
| `line_restore_worst_s` | 1 | Восстановление линии на старте, с, не больше: line-service и realtime-service — до первого 200 на `/healthz`, wallet-service — до `SERVING` |
| `catalog_age_worst_s` | 3 | Возраст последней синхронизации каталога в пробе, с, по `catalog_synced_timestamp_seconds`, не больше |
| `catalog_mismatches` | 0 | Расхождения каталога в Redis с линией в конце прогона: событие, рынок, статус или набор исходов |
| `redis_used_memory_peak_mib` | 5 | Пик `used_memory` общего Redis в пробе, МиБ, не больше |
| `line_rss_slope_mib_per_min`, `line_rss_peak_mib` | 1, 100 | Наклон и пик памяти line-service, не больше |
| `line_goroutines_slope_per_min`, `line_goroutines_peak` | 1, 300 | Наклон и пик числа горутин line-service, не больше |
| `feed_rss_slope_mib_per_min`, `feed_rss_peak_mib` | 1, 80 | Наклон и пик памяти feed-simulator, не больше |
| `feed_goroutines_slope_per_min`, `feed_goroutines_peak` | 1, 40 | Наклон и пик числа горутин feed-simulator, не больше |
| `realtime_rss_slope_mib_per_min`, `realtime_rss_peak_mib` | 1, 100 | Наклон и пик памяти realtime-service, не больше |
| `realtime_goroutines_slope_per_min`, `realtime_goroutines_peak` | 1, 600 | Наклон и пик числа горутин realtime-service, не больше |
| `realtime_goroutines_end_excess` | 2 | На сколько горутин у сервиса больше, чем до первого клиента, когда клиенты прогона ушли, не больше |
| `realtime_connections_end` | 0 | `realtime_connections`, когда клиенты прогона ушли |
| `realtime_delta_latency_p50_ms`, `realtime_delta_latency_p99_ms` | 5, 10 | Задержка дельты от времени Kafka у `LineUpdated` с той же версией исхода до клиента, мс, не больше |
| `realtime_event_latency_p99_ms` | 300 | Задержка личного события ставки от ответа на `POST /bets` до соединения игрока, мс, не больше |
| `realtime_events_missed` | 0 | События принятых ставок, не дошедшие до игрока, у которого было соединение в течение 5 с после ставки |
| `realtime_seq_violations` | 0 | Сообщения клиентам прогона не по протоколу: дельта до снимка или с `seq` не больше прежнего, второй снимок, сообщение топика без подписки, `error`, не JSON |
| `realtime_unexpected_closes` | 0 | Соединения клиентов прогона, закрытые не по их просьбе, не в конце сессии и не на остановке, и подключения, которые не удались |
| `realtime_messages_skipped` | 0 | Наибольшее по пробам значение `realtime_messages_skipped_total`, все топики и причины вместе |
| `realtime_projection_lag_worst_s` | 5 | Отставание копии линии realtime-service в пробе, с, не больше: `projection_lag_seconds` |
| `realtime_shutdown_worst_s` | 1 | Остановка с 20 подключёнными клиентами, от SIGTERM до выхода процесса, с, не больше |

## Профиль smoke {#PRA-BUDGETS-SMOKE}

Профиль smoke — 30 с, 20 запросов/с, 10 ставок/с, 4 чтения/с, 20 обновлений фида/с и 1 состояние игрока/с — держит двадцать бюджетов: нулевые `errors`, `bet_errors`, `idempotency_violations`, `events_lost`, `events_duplicate_effects`, `ledger_invariant_violations`, `watchdog_stalls`, `dlq_messages`, `line_updates_lost`, `line_version_regressions`, `catalog_mismatches`, `rate_limited_unexpected`, `bff_rate_limit_failures`, `bff_redis_pool_timeouts`, `realtime_events_missed`, `realtime_seq_violations`, `realtime_unexpected_closes` и `realtime_messages_skipped`, `reconcile_age_worst_s` 15 и `pgbouncer_wait_worst_ms` 100. Ответы сценария он требует так же, как soak (DEC-100086, DEC-100108, DEC-100112).
