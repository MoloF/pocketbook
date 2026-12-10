---
id: MEC-INFRA
rev: 3
class: canon
tier: 2
title: "Стенды: docker-compose и Terraform"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-OBSERVABILITY, MEC-KAFKA]
---

# Стенды: docker-compose и Terraform

Локальный стенд поднимается одной командой через docker-compose, полный стенд — в kind через Terraform. Облачный стенд вне рамок.

Одна команда `make infra-up` поднимает кластер, Kafka, PostgreSQL, Redis, стек наблюдаемости, дашборды с алертами и сами сервисы. Всё работает в kind (Kubernetes в Docker).

| Модуль | Что создаёт | Чем |
| --- | --- | --- |
| cluster | Локальный Kubernetes и NetworkPolicy: к gRPC доменных сервисов ходит только BFF | Провайдеры kind и kubernetes |
| kafka | Оператор Strimzi, кластер Kafka в режиме KRaft, топики с партициями и репликацией | Helm, манифесты `Kafka` и `KafkaTopic` |
| postgres | Оператор CloudNativePG, один инстанс; схема и роль на каждый сервис, права только на свою схему; PgBouncer в транзакционном режиме и лимиты соединений из таблицы «Лимиты соединений» — способ решается на слое `02-data` | Helm, манифест `Cluster`, провайдер postgresql |
| redis | Redis для BFF | Helm |
| identity | Keycloak: realm, клиент BFF, роли, организации-бренды, тестовые пользователи | Helm и провайдер keycloak |
| observability | Prometheus с Alertmanager, Grafana, Loki, Tempo, OpenTelemetry Collector с tail sampling | Helm: kube-prometheus-stack и чарты Grafana |
| grafana-content | Дашборды, правила алертов, канал уведомлений | Провайдер grafana; JSON дашбордов лежит в репозитории |
| secrets | Ключи шифрования PII, пароли ролей базы | Vault в dev-режиме или Kubernetes Secrets |
| apps | BFF, пять доменных сервисов, realtime-service и нагрузочный job; публичный Ingress у BFF, realtime-service и Keycloak | Helm-чарт на сервис |

```text
infra/
  modules/
    cluster/  kafka/  postgres/  redis/  identity/
    observability/  grafana-content/  secrets/  apps/
  envs/
    local/
      01-platform/    # cluster, operators, CRDs
      02-data/        # Kafka, PostgreSQL, Redis, Keycloak, observability stack
      03-workloads/   # topics, schemas, realm, dashboards, alerts, services
```

Слоёв три, и это вынужденно. Terraform проверяет манифесты кастомных ресурсов на этапе plan, а их CRD появляются только после установки операторов. Провайдеры kubernetes, helm и grafana тоже настраиваются от ресурсов, которых на первом plan ещё нет. `make infra-up` запускает три `terraform apply` подряд.

## Практика

- docker-compose остаётся для быстрого цикла разработки одного сервиса: `make up` поднимает PostgreSQL, PgBouncer, Kafka, Redis, Keycloak, Collector, Prometheus, Grafana, Loki и Tempo, объявляет топики и применяет миграции напрямую в PostgreSQL, мимо PgBouncer. Terraform нужен для полного стенда, нагрузки и демо.
- Топики стенда docker-compose объявлены, авто-создание у брокера выключено. `make up` запускает в контейнере брокера сценарий `deploy/compose/kafka/topics.sh`: он создаёт семь топиков таблицы MEC-KAFKA и сверяет у каждого число партиций и политику очистки; повторный запуск создаёт только недостающее. DLQ-топиков в списке нет: каждый приходит с первым потребителем, которому он нужен (DEC-100042, DEC-100098).
- Сценарий `deploy/compose/postgres/init.sh` создаёт роль и схему сервиса, задаёт роли `CONNECTION LIMIT` (раздел «Лимиты соединений») и `search_path` на её схему: так таблицы общих пакетов попадают в схему сервиса (MEC-PACKAGES).
- PostgreSQL стенда docker-compose работает с `fsync=off`. Ответ на commit по-прежнему приходит после записи журнала, поэтому убийство процесса или контейнера PostgreSQL подтверждённых данных не теряет. Теряет их только падение самой виртуальной машины или отключение питания: этого стенд не проверяет, а его база одноразовая. Настройка действует и в CI, и в контейнерах тестов. Стенд доказывает стойкость к падению процессов, а не к отключению питания. Причина настройки: диск ноутбука не успевал за сбросами журнала из виртуальной машины Docker, и выдержка замирала (DEC-100101).
- Число партиций, фактор репликации, пороги алертов и число реплик сервисов вынесены в переменные. Эксперимент «1, 2, 4 реплики» делается сменой одного значения.
- В CI: `terraform fmt -check`, `terraform validate`, tflint.
- Локальное состояние Terraform лежит в `.gitignore`.
- Версии провайдеров и чартов зафиксированы и сверяются с текущей документацией: API операторов меняется от релиза к релизу.

## PgBouncer

Сервисы ходят в PostgreSQL только через PgBouncer и только в транзакционном режиме, миграции — напрямую (RULE-TRANSACTION-POOLING, ADR-100010). На стенде docker-compose это контейнер `pgbouncer`.

- Образ `ghcr.io/cloudnative-pg/pgbouncer:1.26.1-202611251233-trixie` — неизменяемый тег сборки PgBouncer 1.26.1, а не плавающий `1.26.1`; в образе есть `sh` и `psql` (DEC-100108). В список образов DEC-100026 он не вписан: запись решения не правится, поэтому точный тег записан здесь, а тест `pkg/standtest` сверяет его с образом тестов.
- Порт `127.0.0.1:${PGBOUNCER_PORT}`, 6432; контейнер стартует после того, как PostgreSQL здоров. Конфигурация — `deploy/compose/pgbouncer/pgbouncer.ini` и `pg_hba.conf`; сценарий `start.sh` пишет `auth_file` из паролей в окружении контейнера, пароли живут в `.env`, и затем запускает PgBouncer.
- `pool_mode=transaction` записан глобально, на каждом алиасе и на каждом пользователе. Алиас — имя базы, которое просит клиент; у каждого свой пул серверных соединений к базе `pocketbook`. Алиаса `*` на стенде нет, неизвестный алиас отвергается.
- Каждый алиас принадлежит ровно одному пользователю, роли своего сервиса: `auth_type = hba`, `pg_hba.conf` называет для алиаса его пользователя поимённо, метод `scram-sha-256` по секретам `auth_file`. Алиасы `wallet` и `wallet_load` принадлежат пользователю `wallet`. Пользователь, попросивший чужой алиас, не подходит ни к одной строке и получает отказ; `all`, `sameuser` и файлов имён в `pg_hba.conf` нет (ADR-100011).
- Консоль статистики (`SHOW POOLS`, `SHOW STATS`, `SHOW CONFIG`) открыта только пользователю `pgbouncer_stats`. В PostgreSQL его нет, серверных соединений он не держит; его лимит — 5 клиентов.
- Драйвер pgx работает в режиме по умолчанию, с именованными prepared statements: PgBouncer держит до 200 таких на каждом серверном соединении (`max_prepared_statements`) и готовит недостающий заново. `track_extra_parameters = search_path`: `search_path` из стартового пакета клиента ставится на каждое серверное соединение, которое клиент получает; на это опираются тесты (DEC-100108).
- `make migrate` подключается по строке `<SERVICE>_POSTGRES_MIGRATE_DSN` к PostgreSQL напрямую. После `make up` в `SHOW POOLS` только консоль: миграции прошли мимо пулера.
- Контейнер останавливается сигналом SIGINT (`stop_signal`): по SIGTERM, сигналу Docker по умолчанию, PgBouncer 1.26 ждёт, пока уйдут все клиенты, и подключённый сервис держит `make down` весь срок остановки; по SIGINT он ждёт только транзакций в полёте.
- Тесты `pkg/standtest` поднимают PgBouncer того же образа с тем же `start.sh`, той же конфигурацией и тем же `pg_hba.conf`. К ним добавлены алиас `*` для баз тестов `test_N` с лимитами пользователя `wallet`, 38 серверных соединений и 88 клиентов, и строка `pg_hba.conf`, которая пускает туда роль сервиса. Код под тестом ходит через PgBouncer, миграции и администратор тестов — напрямую (DEC-100107).

## Лимиты соединений

Единица лимита — роль сервиса; лимит записан явно на каждом слое, общего резерва нет (RULE-CONNECTION-LIMITS-PER-ROLE, DEC-100105). Слои, сверху вниз:

1. Пул соединений клиента: у сервиса — на реплику, переменной `<SERVICE>_POSTGRES_POOL_MAX_CONNS`.
2. Алиас в PgBouncer: клиенты `max_db_client_connections`, серверный пул `pool_size`, равный `max_db_connections`.
3. Пользователь в PgBouncer, все его алиасы вместе: клиенты `max_user_client_connections`, серверные соединения `max_user_connections`. Собственный `pool_size` пользователю не задаётся: PgBouncer ставит его размером каждого пула пользователя вместо размера алиаса (DEC-100108).
4. Роль в PostgreSQL: `CONNECTION LIMIT` — серверные соединения пользователя и ещё 2 на миграции.

Клиентский лимит алиаса равен сумме пулов его клиентов, без запаса. Клиент сверх лимита ждёт в очереди своего пула и через `query_wait_timeout` получает ошибку; соединений другой роли он не берёт.

### Значения по умолчанию

| Строка | Пул клиента | Клиенты PgBouncer | Серверный пул PgBouncer | `CONNECTION LIMIT` роли | `query_wait_timeout` |
| --- | --- | --- | --- | --- | --- |
| Алиас `wallet`: wallet-service | 10 на реплику | 40: 4 реплики по 10 | 10 | в лимите роли `wallet` | 5 с |
| Алиас `wallet_load`: программа нагрузки `load/soak` | 16 + 32: операции ledger и конвейер | 48 | 28 | в лимите роли `wallet` | 5 с |
| Пользователь и роль `wallet`, итого | — | 88 | 38 | 40 = 38 + 2 | 5 с |
| Алиас, пользователь и роль `settlement`: settlement-service, на своём этапе | 10 на реплику | 40 | 10 | 12 = 10 + 2 | 5 с |
| Алиас, пользователь и роль `player`: player-service, на своём этапе | 5 на реплику | 20 | 5 | 7 = 5 + 2 | 5 с |
| Миграции: goose напрямую | — | — | — | 2 в лимите каждой роли | — |
| Администратор стенда: суперпользователь | — | — | — | `superuser_reserved_connections` 3 и свободный остаток | — |

Остальное в PgBouncer тоже записано явно: `reserve_pool_size` 0 глобально, на каждом алиасе и на каждом пользователе; `min_pool_size` 0; `default_pool_size` 5 — для алиаса без своего размера, на стенде такого нет; `idle_transaction_timeout` 30 с на пользователя — транзакция, брошенная открытой, теряет клиента; `max_client_conn` 160 при клиентах пользователей 88 + 40 + 20 и 5 консоли, итого 153.

Арифметика PostgreSQL: `max_connections` 100 и `superuser_reserved_connections` 3 заданы явно в команде контейнера `postgres`, контейнеры тестов идут с той же командой. Ролям остаётся 97. Сумма `CONNECTION LIMIT`: 40 + 12 + 7 = 59, свободно 38; проверка требует не меньше 10. На стенде сейчас только роль `wallet`; строки `settlement` и `player` приходят на стенд на своих этапах с этими числами.

Числа меняются только вместе с этой таблицей и тестом. Если, например, пулу `wallet_load` понадобится 32 серверных соединения, пользователь `wallet` вырастет до 42, а роль — до 44; иначе тест покраснеет.

### Проверка

Тест `pkg/standtest` читает `compose.yaml`, `postgres/init.sh`, `pgbouncer.ini` и `pg_hba.conf` и краснеет, когда:

- роль, которая входит в базу, не имеет `CONNECTION LIMIT` или имеет −1, или не заведена пользователем PgBouncer со своими лимитами;
- у алиаса не задан или равен нулю `pool_size`, `max_db_connections` или `max_db_client_connections`; у пользователя нет `max_user_connections`, `max_user_client_connections`, `query_wait_timeout` или `idle_transaction_timeout`; пользователь задаёт свой `pool_size`;
- режим не `transaction` — глобально, на алиасе или на пользователе, в том числе оставлен по умолчанию; `reserve_pool_size` не 0; на стенде есть алиас `*`;
- алиас не принадлежит ни одному пользователю или принадлежит двум; `pg_hba.conf` называет не алиас, `all`, консоль для чужой учётной записи или метод не `scram-sha-256`; `auth_type` не `hba`;
- не сходятся суммы: серверные пулы алиасов пользователя больше его `max_user_connections`, их клиенты больше его `max_user_client_connections`; `max_user_connections` + 2 больше `CONNECTION LIMIT` роли; клиенты всех пользователей больше `max_client_conn`; сумма `CONNECTION LIMIT` ролей больше `max_connections` − `superuser_reserved_connections` − 10; `compose.yaml` не задаёт `max_connections`;
- образ PgBouncer стенда не равен образу тестов.

Тест изоляции поднимает две роли с тесными лимитами на каждом слое: роль A держит все свои соединения в открытых транзакциях, запрос роли B проходит быстрее 200 мс без ожидания в PgBouncer, лишний клиент A получает ошибку по `query_wait_timeout`, прямое подключение A сверх `CONNECTION LIMIT` отвергается. Задание `stand` в CI после `make up` спрашивает живой стенд: роли, которая входит в базу без лимита, кроме суперпользователя, нет; `SHOW CONFIG` даёт `pool_mode` `transaction`; в `SHOW POOLS` только консоль.
