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

## Как ставятся числа {#PRA-BUDGETS-RULE rev=6}

Бюджет — худшее, что намерено, умноженное на 2–3 (DEC-100104, DEC-100119). Нули стоят у потерь, регрессий, расхождений, открытого лимита и пропущенных сообщений, доля частоты — 0.95, наклоны памяти, кучи Go и горутин — 1 у каждого процесса; наклон горутин считается по минимумам целых окон в 30 с, у BFF — за вычетом запросов в обработке (PRA-STAB-SOAK, DEC-100152).

- Бюджеты ставок, событий и копии линии wallet-service — стартовые числа плана T-0010, с большим запасом.
- Бюджеты цепочки линии — по шести выдержкам на ноутбуке и первой на раннере CI.
- Бюджеты BFF — по двум выдержкам этапа на ноутбуке. Худший пик памяти BFF — 54.6 МиБ, поэтому 100 МиБ плана, меньше удвоенного худшего, стали 150; горутин было до 118, их пик остался 300. Через BFF каталог отвечал за 1.6 мс в медиане и 5.8 мс в p99, `POST /bets` — за 7.1 и 16.2 мс, и бюджеты запросов и ставок остались прежними.
- Бюджеты realtime-service (RM-0008, PR-100256) — по пяти выдержкам этапа на ноутбуке и выдержкам раннера CI 48844024595, 48851398793 и 48875238209, с округлением вверх до целого. Пик горутин поднят с 400 плана до 600 при худшем 243, задержка события ставки p99 снижена с 500 до 300 мс при худшем 101. Задержка дельты p50 снижена с 20 до 5 мс: худшее — 1.78 мс на раннере CI, 5 — 2.8 раза больше. Её p99 по ноутбуку было 10 мс при худшем 3.01, но на раннере CI оно росло: 3.64, 5.25 и 6.00 мс в трёх прогонах, и 10 стало меньше удвоенного худшего; теперь 15 — 2.5 раза больше. Отставание копии линии осталось 5 с, как у wallet-service: ни одна проба отставания не показала.
- Лишних горутин в конце у realtime-service — 2, а не 10 плана. В пяти выдержках, по которым ставились бюджеты, лишней была одна: Prometheus держал соединение к `/metrics` между опросами. С тех пор `/healthz` и `/metrics` закрывают соединение после каждого запроса, и бюджет был 1. Первая приёмочная выдержка с личными событиями от концов партиций (DEC-100132, DEC-100133) кончилась с одной лишней — самим бюджетом, и по этому правилу он стал 2. На раннере CI выдержки этапа 10 намерили 2, и бюджет стал 4 — вдвое больше худшего (DEC-100104). Соединение, чьи горутины не кончились, оставляет две, и этот бюджет один бы его пропустил; но соединение остаётся в счёте, и `realtime_connections_end`, 0, валит прогон.
- Остановка realtime-service стоит не по этому правилу: 1 с при худшем 0.024. Остановка, которая ждёт неответившего клиента или выхода Kafka из групп, длится 5 с и больше, и 1 с её ловит, а бюджет меньше судил бы планировщик.
- Бюджеты расчёта (RM-0009) — по двум выдержкам этапа на ноутбуке и калибровочной, затем по приёмочным `soak-20261212T005724Z` и `soak-20261212T010320Z` и трём выдержкам раннера CI: 48912176380 (PR #18), 48914328183 (PR #18 после первого подъёма бюджета) и 48915634225 (`main` после PR #18). Память settlement-service 41.5 МиБ → 100, горутины 134 → 300, возраст outbox 0.097 с → 1, как у wallet-service. Ставки без расчёта в конце, расхождения денег и устаревшие применённые версии — нули.
- Задержку расчёта задаёт раннер CI: он медленнее ноутбука, где худшее p50 было 185 мс, p99 — 1588 мс. На CI p50 — 210 и 251 мс, p99 — 2005, 1909 и 2817 мс при худшем отдельном расчёте 3242 мс. Бюджет p99 — 8000 мс, 2.84 худшего, p50 — 750 мс, 3 худших (DEC-100104). 2000 мс плана, затем 3200 (DEC-100140) и 5000 падали ниже удвоенного худшего по мере прихода прогонов CI.
- Отставание групп расчёта — 150 сообщений: худшее 51 у `wallet-settlement` на ноутбуке и 19 на CI, × 3 — верх диапазона, потому что раннер CI на этапе 8 шёл хуже ноутбука.
- Наклон памяти settlement-service — 1, как у каждого процесса, хотя на раннере CI он был 0.54, 0.69 и 0.21 МиБ/мин, а запас — вдвое и меньше; тот же вопрос для wallet-service — карточка C-0010.
- `worker_pool_acquire_wait_s` (DEC-100139) — пол, а не худшее × 2–3: каждый прогон, CI тоже, намерил 0 с, и умножать нечего. 1 с за прогон — несколько миллисекунд на открытие соединения и ничего больше, а голодный пул ждёт на большинстве захватов relay, около десяти в секунду, и набирает секунды и десятки секунд за пять минут. Метрика считает только захваты, которые соединение получили: брошенный по сроку в неё не входит, его видят `outbox_age_worst_s` и `watchdog_stalls`.
- Память процесса (RM-0010, DEC-100148) — на macOS его phys_footprint, `footprint -f bytes` раз в 5 с, на Linux и в CI — RSS из `/metrics`. Бюджеты `*memory_slope_mib_per_min` и `*memory_peak_mib` заменили `*rss_*` с прежними числами. У каждого процесса есть и наклон кучи Go в использовании, `*heap_slope_mib_per_min`, 1 МиБ/мин, только в soak. Причина — RSS player-service на ноутбуке рос на 0.29–2.06 МиБ/мин в девяти выдержках из семнадцати без утечки: живая куча стояла на 5.9–8.6 МиБ, footprint — ровно. Go отдаёт страницы через `madvise(MADV_FREE_REUSABLE)`, и macOS убирает их из footprint сразу, а из `resident_size` — только когда память понадобится; на Linux такой разницы нет.
- Бюджеты player-service (RM-0010) — по двум приёмочным выдержкам на ноутбуке, `soak-20261212T084724Z` и `soak-20261212T085318Z`, и выдержкам раннера CI. Прогон 49044022416 — PASS, 127 проверок из 127: наклон памяти player-service 0.03 МиБ/мин, наклон горутин BFF 0, канарейка 0. Прогон 49045721503 красный на 503 `DELETE /me` — поиск пользователя в Keycloak упирался в срок, теперь пользователь берётся по записанной связи (MEC-PII, PR-100324), — и на наклоне горутин BFF 1.043 по прежней мере, которую сменил DEC-100152. Пик памяти 24.2 МиБ → 100, горутин 23 → 300, возраст outbox 0.006 с → 1, как у остальных. Задержка `/me` p99 — от начала запроса до ответа BFF — на ноутбуке 5.3 мс, бюджет — 200 мс плана. Вход по почте p99 на ноутбуке 40.1 мс, бюджет — 1000 мс, пока прогоны CI не зададут его сами. `player_pool_acquire_wait_s` — пол, как `worker_pool_acquire_wait_s` (DEC-100139): каждый прогон намерил 0 с. Потерянные версии игрока, расхождения его проекции и находки канарейки — нули (DEC-100143).
- `player_signup_retries` и `player_erase_retries` — пол, 3 за прогон: худшее намеренное — 0. Повтор `POST /signup` или `DELETE /me` после 503 — не ошибка, если последняя попытка прошла (MEC-BFF-REST); их рост значит, что регистрация или удаление начали отказывать.
- `realtime_guest_personal_events` (RM-100001) — ноль, как у потерь, а не худшее × 2–3: личное событие у гостя — чужие данные (DEC-100172).

Что память линии ограничена, доказывает не пик исходов, а пустая линия в конце прогона (PRA-STAB-SOAK).

## Профиль soak {#PRA-BUDGETS-SOAK rev=6}

У профиля soak сто шесть бюджетов; он идёт 5 минут на 100 запросах/с, 50 ставках/с, 20 чтениях/с, 100 обновлениях фида/с и 1 состоянии игрока/с. С RM-0009 фид правит 5% результатов (`result_correction_share` 0.05, MEC-LINE). С RM-100001 рядом с игроками realtime-service весь прогон читают двадцать гостей бренда прогона: билет `POST /realtime/guest-ticket` без игрока, подписка на `live`.

| Бюджет | Значение | О чём |
| --- | --- | --- |
| `latency_p50_ms`, `latency_p95_ms`, `latency_p99_ms`, `latency_worst_ms` | 5, 20, 50, 1000 | Задержка запроса, мс, не больше: со ставками — каталога через BFF |
| `errors`, `hangs` | 0, 0 | Запросы с ответом не 200 и запросы без ответа; 404 события, ушедшего из каталога, — не ошибка |
| `memory_slope_mib_per_min`, `heap_slope_mib_per_min`, `memory_peak_mib` | 1, 1, 200 | Наклон памяти, наклон кучи Go и пик памяти wallet-service, не больше |
| `goroutines_slope_per_min`, `goroutines_peak` | 1, 400 | Наклон и пик числа горутин wallet-service, не больше |
| `rate_share` | 0.95 | Доля целевой частоты запросов, не меньше |
| `ledger_invariant_violations` | 0 | Наибольшее по пробам значение метрики сервиса |
| `reconcile_age_worst_s` | 15 | Возраст последней успешной сверки в пробе, с, не больше: так измеряется «сверка идёт» |
| `pool_in_use_share` | 0.9 | Доля занятых соединений пула в пробе, не больше; для каждого пула отдельно — запросов и расчётов wallet-service, пула settlement-service — и для пула Redis BFF. Пул фона wallet-service и пул player-service долей не судятся: их доля остаётся в отчёте наблюдением, а судит их ожидание (DEC-100139) |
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
| `rate_limited_unexpected` | 0 | Ответы 429 кому-либо, кроме шумного игрока |
| `bff_memory_slope_mib_per_min`, `bff_heap_slope_mib_per_min`, `bff_memory_peak_mib` | 1, 1, 150 | Наклон памяти, наклон кучи Go и пик памяти BFF, не больше |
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
| `line_memory_slope_mib_per_min`, `line_heap_slope_mib_per_min`, `line_memory_peak_mib` | 1, 1, 100 | Наклон памяти, наклон кучи Go и пик памяти line-service, не больше |
| `line_goroutines_slope_per_min`, `line_goroutines_peak` | 1, 300 | Наклон и пик числа горутин line-service, не больше |
| `feed_memory_slope_mib_per_min`, `feed_heap_slope_mib_per_min`, `feed_memory_peak_mib` | 1, 1, 80 | Наклон памяти, наклон кучи Go и пик памяти feed-simulator, не больше |
| `feed_goroutines_slope_per_min`, `feed_goroutines_peak` | 1, 40 | Наклон и пик числа горутин feed-simulator, не больше |
| `realtime_memory_slope_mib_per_min`, `realtime_heap_slope_mib_per_min`, `realtime_memory_peak_mib` | 1, 1, 100 | Наклон памяти, наклон кучи Go и пик памяти realtime-service, не больше |
| `realtime_goroutines_slope_per_min`, `realtime_goroutines_peak` | 1, 600 | Наклон и пик числа горутин realtime-service, не больше |
| `realtime_goroutines_end_excess` | 4 | На сколько горутин у сервиса больше, чем до первого клиента, когда клиенты прогона ушли, не больше |
| `realtime_connections_end` | 0 | `realtime_connections` гостей и игроков вместе, когда клиенты прогона ушли |
| `realtime_delta_latency_p50_ms`, `realtime_delta_latency_p99_ms` | 5, 15 | Задержка дельты от времени Kafka у `LineUpdated` с той же версией исхода до клиента, мс, не больше |
| `realtime_event_latency_p99_ms` | 300 | Задержка личного события ставки от ответа на `POST /bets` до соединения игрока, мс, не больше |
| `realtime_events_missed` | 0 | События принятых ставок, не дошедшие до игрока, у которого было соединение в течение 5 с после ставки |
| `realtime_seq_violations` | 0 | Сообщения клиентам прогона не по протоколу: дельта до снимка или с `seq` не больше прежнего, второй снимок, сообщение топика без подписки, `error`, не JSON |
| `realtime_unexpected_closes` | 0 | Соединения клиентов прогона, закрытые не по их просьбе, не в конце сессии и не на остановке, и подключения, которые не удались |
| `realtime_guest_personal_events` | 0 | Личные события, пришедшие двадцати гостям прогона, пока игроки их бренда ставят (DEC-100172) |
| `realtime_messages_skipped` | 0 | Наибольшее по пробам значение `realtime_messages_skipped_total`, все топики и причины вместе |
| `realtime_projection_lag_worst_s` | 5 | Отставание копии линии realtime-service в пробе, с, не больше: `projection_lag_seconds` |
| `realtime_shutdown_worst_s` | 1 | Остановка с 20 подключёнными клиентами, от SIGTERM до выхода процесса, с, не больше |
| `settlement_memory_slope_mib_per_min`, `settlement_heap_slope_mib_per_min`, `settlement_memory_peak_mib` | 1, 1, 100 | Наклон памяти, наклон кучи Go и пик памяти settlement-service, не больше |
| `settlement_goroutines_slope_per_min`, `settlement_goroutines_peak` | 1, 300 | Наклон и пик числа горутин settlement-service, не больше |
| `settlement_latency_p50_ms`, `settlement_latency_p99_ms` | 750, 8000 | Задержка расчёта от времени Kafka у версии результата в `feed.results` до `BetSettlementApplied` этой версии, мс, не больше |
| `settlement_unsettled_end` | 0 | Ставки прогона, которые через 30 с после закрытия рынков не рассчитаны по последней версии результата своего исхода и не возвращены |
| `settlement_money_mismatches` | 0 | Ставки, у которых проведённое на `cash` и `debt` игрока или выплата в строке ставки не равны цели: выплате применённой версии, у возвращённой — сумме ставки |
| `settlement_stale_applied` | 0 | `BetSettlementApplied` версии не новее уже применённой к той же ставке |
| `settlement_outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события settlement-service в пробе, с, не больше |
| `settlement_consumer_lag_worst` | 150 | Отставание каждой группы расчёта в пробе — `settlement-results`, `settlement-bets`, `wallet-settlement`, — сообщений по всем партициям, не больше |
| `player_memory_slope_mib_per_min`, `player_heap_slope_mib_per_min`, `player_memory_peak_mib` | 1, 1, 100 | Наклон памяти, наклон кучи Go и пик памяти player-service, не больше |
| `player_goroutines_slope_per_min`, `player_goroutines_peak` | 1, 300 | Наклон и пик числа горутин player-service, не больше |
| `player_latency_p99_ms` | 200 | Задержка вызова `/me` от начала запроса до ответа BFF, все маршруты вместе, мс, не больше |
| `signin_latency_p99_ms` | 1000 | Задержка `POST /signin`, входа по почте через BFF, от начала запроса до ответа, мс, не больше |
| `player_outbox_age_worst_s` | 1 | Возраст самого старого неотправленного события player-service в пробе, с, не больше |
| `player_pool_acquire_wait_s` | 1 | Сколько захваты соединения пула player-service ждали за прогон, с, не больше, как у пула фона wallet-service (DEC-100139) |
| `player_events_lost` | 0 | Версии игроков, которые вызовы прогона породили, — регистрация, смена лимита, удаление, — не дошедшие до `player.events` |
| `player_projection_mismatches` | 0 | Игроки прогона, которых проекция wallet-service в конце держит с другой версией, лимитом или признаком удаления |
| `player_signup_retries`, `player_erase_retries` | 3, 3 | Повторы `POST /signup` и `DELETE /me` после ответа 503 за прогон, не больше |
| `pii_canary_hits` | 0 | Места, где канарейка нашла маркер персональных данных прогона: логи, спаны, Kafka, таблицы, база и лог Keycloak (MEC-PII) |

## Профиль smoke {#PRA-BUDGETS-SMOKE rev=4}

Профиль smoke — 30 с, 20 запросов/с, 10 ставок/с, 4 чтения/с, 20 обновлений фида/с и 1 состояние игрока/с — держит двадцать восемь бюджетов: нулевые `errors`, `bet_errors`, `idempotency_violations`, `events_lost`, `events_duplicate_effects`, `ledger_invariant_violations`, `watchdog_stalls`, `dlq_messages`, `line_updates_lost`, `line_version_regressions`, `catalog_mismatches`, `rate_limited_unexpected`, `bff_rate_limit_failures`, `bff_redis_pool_timeouts`, `realtime_events_missed`, `realtime_seq_violations`, `realtime_unexpected_closes`, `realtime_guest_personal_events`, `realtime_messages_skipped`, `settlement_unsettled_end`, `settlement_money_mismatches`, `settlement_stale_applied`, `player_events_lost`, `player_projection_mismatches` и `pii_canary_hits`, `reconcile_age_worst_s` 15, `pgbouncer_wait_worst_ms` 100 и `signin_latency_p99_ms` 1000. Памяти smoke не судит: ADR-001 судит её по прогонам от пяти минут. Фид в нём тоже правит 5% результатов. Ответы сценария, перерасчёт и возвраты до и после расчёта он требует так же, как soak (DEC-100086, DEC-100108, DEC-100112, DEC-100140).
