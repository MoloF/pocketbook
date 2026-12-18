---
id: MEC-INFRA
rev: 15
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
| postgres | Оператор CloudNativePG, один инстанс; схема и роль на каждый сервис, права только на свою схему; PgBouncer в транзакционном режиме и лимиты соединений MEC-CONNECTION-LIMITS — способ решается на слое `02-data` | Helm, манифест `Cluster`, провайдер postgresql |
| redis | Один Redis на все сервисы, с пределами и пользователями MEC-INFRA-REDIS (DEC-100116): каталог и словарь названий line-service, счётчики BFF | Helm |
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

- docker-compose остаётся для быстрого цикла разработки одного сервиса: `make up` поднимает PostgreSQL, PgBouncer, Kafka, Redis, Keycloak, Collector, Prometheus, Grafana, Loki, Tempo и прокси `web-proxy` — одиннадцать контейнеров, — объявляет топики и тем же `make migrate` применяет миграции напрямую в PostgreSQL, мимо PgBouncer, и настройки брендов стенда. Terraform нужен для полного стенда, нагрузки и демо.
- Топики стенда docker-compose объявлены, авто-создание у брокера выключено. `make up` запускает в контейнере брокера сценарий `deploy/compose/kafka/topics.sh`: он создаёт восемь топиков таблицы MEC-KAFKA и DLQ-топики работающих потребителей и сверяет у каждого число партиций, политику очистки и настройки топика; повторный запуск создаёт только недостающее, а топик с другими значениями валит `make up`. DLQ-топик приходит с первым потребителем, которому он нужен (DEC-100042, DEC-100098): с RM-0005 это `player.events.dlq` и `line.odds.dlq` — туда читатели wallet-service уводят сообщение, которое не обработать никогда (DEC-100095); с RM-0006 — `feed.odds.dlq` и `feed.results.dlq`, куда line-service группой `line` уводит сообщение фида, которое не применить никогда; с RM-0009 — `bet.events.dlq` для группы `settlement-bets` settlement-service и `settlement.events.dlq` для группы `wallet-settlement` wallet-service, а `feed.results.dlq` делит с line-service группа `settlement-results`; с RM-100001 — `feed.events.dlq` группы `line` line-service. У `line.odds` и `feed.events` сжатие задано на самом топике (`segment.ms` 600000, `min.cleanable.dirty.ratio` 0.1, `delete.retention.ms` 3600000, MEC-KAFKA) и сверяется так же, как политика. DLQ-топик не сжимается, какой бы ни была политика его источника: каждое сообщение в нём — отдельный алерт, и позднее сообщение того же ключа не должно вытеснить раннее.
- Kafka стенда docker-compose хранит записи топиков с политикой delete 6 часов: брокер получает `log.retention.ms` 21600000 и закрывает сегмент через час, `log.roll.ms` 3600000 (`KAFKA_LOG_RETENTION_MS` и `KAFKA_LOG_ROLL_MS` в `deploy/compose/compose.yaml`, те же у брокера тестов `pkg/standtest`). Kafka удаляет только закрытый сегмент, а со сроком 7 дней и сегментом 1 ГиБ брокера по умолчанию ни одна партиция стенда сегмента не закрывала: не удалялось ничего, и записи прогонов копились днями. 6 часов — горизонт названий истории в Redis стенда (DEC-100174): срок покрывает выдержку с канарейкой, e2e и вечер demo. Цена: потребитель, остановленный на стенде дольше 6 часов, удалённого уже не прочтёт, и сообщение DLQ живёт столько же. Чтение линии с начала срок не трогает: сжимаемый топик держит последнюю запись каждого ключа, какой бы старой она ни была. `line.odds` и `feed.events` сохраняют свои `segment.ms` и `delete.retention.ms`, а `player.events` и `__consumer_offsets` теперь закрывают сегмент раз в час, и сжатие до них доходит. Тест `pkg/standtest` сверяет на брокере тестов срок и сегмент каждого объявленного топика. Брокер kind не меняется. Журналы остаются в слое контейнера, без тома (DEC-100023): том перенёс бы рост, а не остановил его.
- Диск Kafka стенда меряют её собственным счётом — суммой партиций из log-dirs брокера — и `du` каталога данных, а не размером слоя по `docker ps -s` (DEC-100214). Каждый активный сегмент заранее заводит разреженные `.index` и `.timeindex` по 10 МиБ, и у 230 партиций слой показывает около 3,8 ГБ сразу после `make up` и около 4,9 ГБ после выдержки, а счёт Kafka после неё — 30,5 МиБ (`du` — 35 МБ). Выдержка добавляет около 30 МиБ, 10 часов demo — 0,1–0,2 ГиБ; на свежем стенде после десяти выдержек подряд журналы по этой мере не больше 1 ГиБ. Рост за прогон показывает отчёт выдержки (PRA-STAB-SOAK).
- Сценарий `deploy/compose/postgres/init.sh` создаёт роль и схемы сервиса — у wallet-service это `wallet` и `bet`, у settlement-service — `settlement`, у player-service — `player`, — задаёт роли `CONNECTION LIMIT` (MEC-CONNECTION-LIMITS) и `search_path` на схему, названную по сервису: так таблицы общих пакетов попадают в схему сервиса (MEC-PACKAGES). Миграции сервиса называют схему каждой своей таблицы. Учётная запись стенда, кроме ролей и схем, только читает: ею задание `stand` в CI проверяет стенд, а канарейка `make load` копирует все таблицы (MEC-PII).
- Последний шаг `make migrate` — настройки брендов стенда, `Brand A` и `Brand B`, организаций `brand-a` и `brand-b` realm, из `deploy/compose/wallet/brands.sql` (DEC-100175): `psql` в контейнере PostgreSQL ролью `wallet` по TCP, одним из двух соединений её миграций (MEC-CONNECTION-LIMITS), одной транзакцией; пароль берётся из окружения контейнера и в командную строку хоста не попадает. Файлу нужны таблицы этого дерева, поэтому шаг идёт, только когда `MIGRATIONS_ROOT` — сам репозиторий; миграции другого дерева, `main` перед веткой в CI (MEC-REPOSITORY), применяются без него, и команда говорит, что настройки ждут `make migrate` этого дерева. Неудачный шаг валит команду. Бренд, у которого настройки уже есть, их сохраняет, валюты тоже: правка через `PUT /admin/brand` переживает следующий `make migrate`. Бренд прогона выдержки получает настройки от админа прогона через BFF (PRA-ENG-SOAK-SCENARIO).
- Prometheus стенда — контейнер — опрашивает `/metrics` процессов хоста по `deploy/compose/prometheus.yaml` через `host.docker.internal`; с RM-100001 и сервер сайта, задание `site`, порт 8091 (`SITE_ADMIN_ADDR`, MEC-WEB). Поэтому `make load` и `make e2e` запускают адреса `/metrics` на всех интерфейсах.
- Collector стенда работает пользователем, который запускает `make` (`HOST_UID:HOST_GID`), и пишет все спаны прогона в `load/reports/spans` для канарейки; `make up` создаёт этот каталог заранее, от того же пользователя (MEC-OBSERVABILITY, MEC-PII).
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
- Каждый алиас принадлежит ровно одному пользователю, роли своего сервиса: `auth_type = hba`, `pg_hba.conf` называет для алиаса его пользователя поимённо, метод `scram-sha-256` по секретам `auth_file`. Алиасы `wallet`, `wallet_worker`, `wallet_settlement` и `wallet_load` принадлежат пользователю `wallet`, алиас `settlement` — пользователю `settlement`, алиас `player` — пользователю `player`. Пользователь, попросивший чужой алиас, не подходит ни к одной строке и получает отказ; `all`, `sameuser` и файлов имён в `pg_hba.conf` нет (ADR-100011).
- Консоль статистики (`SHOW POOLS`, `SHOW STATS`, `SHOW CONFIG`) открыта только пользователю `pgbouncer_stats`. В PostgreSQL его нет, серверных соединений он не держит; его лимит — 5 клиентов.
- Драйвер pgx работает в режиме по умолчанию, с именованными prepared statements: PgBouncer держит до 200 таких на каждом серверном соединении (`max_prepared_statements`) и готовит недостающий заново. `track_extra_parameters = search_path`: `search_path` из стартового пакета клиента ставится на каждое серверное соединение, которое клиент получает; на это опираются тесты (DEC-100108).
- `make migrate` подключается по строке `<SERVICE>_POSTGRES_MIGRATE_DSN` к PostgreSQL напрямую. После `make up` в `SHOW POOLS` только консоль: миграции прошли мимо пулера.
- Контейнер останавливается сигналом SIGINT (`stop_signal`): по SIGTERM, сигналу Docker по умолчанию, PgBouncer 1.26 ждёт, пока уйдут все клиенты, и подключённый сервис держит `make down` весь срок остановки; по SIGINT он ждёт только транзакций в полёте.
- Тесты `pkg/standtest` поднимают PgBouncer того же образа с тем же `start.sh`, той же конфигурацией и тем же `pg_hba.conf`. К ним добавлены алиас `*` для баз тестов `test_N` с лимитами трёх алиасов `wallet`, `wallet_worker` и `wallet_load` вместе, 42 серверных соединения и 104 клиента, — пользователь сервиса ограничивает их и сам, `settlement` пускает 10 и 40, — и строки `pg_hba.conf`, которые пускают туда роль сервиса пакета и роль второго сервиса, если тест поднимает схемы двух сервисов в одной базе, как e2e расчёта (DEC-100140). Код под тестом ходит через PgBouncer, миграции и администратор тестов — напрямую (DEC-100107). Тест, которому нужно увидеть лимит алиаса в работе — например, четыре серверных соединения фона wallet-service, — поднимает свой PgBouncer с `pgbouncer.ini` и `pg_hba.conf` стенда, алиасы которого ведут в базу этого теста.

## Лимиты соединений

Лимиты соединений каждой роли на каждом слое — пул клиента, алиас и пользователь PgBouncer, `CONNECTION LIMIT` роли, — их суммы и их проверка записаны в MEC-CONNECTION-LIMITS.

## Redis

Общий Redis стенда — его пределы, пользователи ACL и права, память словаря названий и их проверка — описан в MEC-INFRA-REDIS: раздел переехал туда, когда файл дошёл до предела размера.

## Keycloak

Контейнер `keycloak`: образ `quay.io/keycloak/keycloak:26.8.2`, `start-dev --import-realm`, порт `127.0.0.1:${KEYCLOAK_PORT}`. На старте он импортирует realm `pocketbook` из `deploy/compose/keycloak/pocketbook-realm.json`; что в нём, описывает MEC-BFF. Паролей и секретов в файле нет, только плейсхолдеры `${NAME}`: значения приходят в окружение контейнера из `.env` через `compose.yaml`. Порт управления 9000 не публикуется: `KC_HEALTH_ENABLED` открывает на нём `/health/ready`, который спрашивает healthcheck контейнера, а `KC_METRICS_ENABLED` — `/metrics`, откуда выдержка изнутри контейнера читает паузы сборщика JVM (PRA-ENG-SOAK-SCENARIO).

Тест `pkg/standtest` краснеет, когда пароль или секрет в файле realm записан значением или хэшем, а не плейсхолдером; переменной плейсхолдера нет в `.env.example` или в окружении контейнера; `compose.yaml` не импортирует realm. Задание `stand` в CI входит игроком `brand-a`, логином `019b2400-0000-7000-8000-00000000000a`, через клиент входа BFF `pocketbook-bff-signin`; пароль и секрет клиента подаёт `curl` на стандартный ввод. Оно проверяет токен: `sub` — этот логин, аудитория `pocketbook-bff`, роль ровно `player`, организация `brand-a` с её id, почты нет, токен доступа живёт 300 с, refresh — 7 суток. Тот же пароль игрока через `pocketbook-dev` получает 401: игрок входит только через BFF.

## web-proxy

Контейнер `web-proxy` — nginx, образ `nginx:1.30.9-alpine`, конфигурация `deploy/compose/web-proxy/nginx.conf`: один источник на бренд и на back-office для браузера (DEC-100162). Порт `127.0.0.1:${WEB_PROXY_PORT}`, 8000, закреплён: его называют источники и адрес возврата в realm (MEC-WEB); healthcheck спрашивает `/healthz` самого прокси. Маршруты хостов, замена `X-Forwarded-For`, журнал без строки запроса, cookie и `Authorization` и его проверка — MEC-WEB, раздел «Один источник на бренд».

- **`X-Forwarded-Host`.** Прокси передаёт апстримам `$http_host` — хост с портом, каким его видит браузер: `$host` порта не несёт, а сайт пишет `canonical` и `sitemap.xml` с портом 8000. Сайт верит заголовку, только когда в нём тот же домен, что в `Host` (MEC-WEB, «Сервер сайта»).
- **Апстримы на хосте, как у Prometheus** (DEC-100171). BFF, WebSocket realtime-service и сервер сайта — процессы хоста, а не контейнеры: прокси достаёт их по имени `host.docker.internal`, которое compose ведёт на шлюз хоста (`extra_hosts: host.docker.internal:host-gateway`). Поэтому они слушают все интерфейсы: `make load`, `make e2e` и `make demo` запускают API BFF (8084), WebSocket realtime-service (8086) и страницы сервера сайта (8090) на `0.0.0.0`, как `/metrics` сервисов для Prometheus; значения по умолчанию в коде и в `.env.example` остаются `127.0.0.1` (DEC-100178). Цена, принятая DEC-100171: на время прогона API и WebSocket видны из локальной сети машины.
- **Своя сеть.** Прокси стоит один в сети compose `web` с постоянной подсетью `WEB_PROXY_SUBNET`, 172.31.250.0/28, на постоянном адресе `WEB_PROXY_ADDR`, 172.31.250.2 (`ipv4_address`). На Linux сервисы видят соединения прокси с этого адреса, и Makefile передаёт сервисам, которые запускает, `BFF_TRUSTED_PROXIES` — `WEB_PROXY_ADDR`/32, а не подсеть: её шлюз — хост, через который приходят браузеры, и с доверенным шлюзом все браузеры делили бы один лимит. На macOS OrbStack ведёт `host.docker.internal` на loopback Mac, соединение приходит с `127.0.0.1`, и годится значение `.env` (MEC-WEB). Подсеть, которая пересеклась с сетью машины, меняют в `.env` вместе с адресом прокси в ней.
- **Back-office.** Прокси отдаёт хосту `bo.localhost` сборку `web/backoffice` из `build/client`: compose монтирует пакет только для чтения — не каталог сборки, который новая сборка заменяет. Путь без файла — `index.html`, без сборки — 404. Собирает её `make load`, а с ним `make e2e` и `make demo`: `pnpm --dir web/backoffice run build`. Каждому `<script` в `index.html` прокси ставит nonce ответа, `$request_id`, и шлёт CSP `default-src 'self'; script-src 'self' 'nonce-…'; style-src 'self'; img-src 'self' data:; connect-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'`: скрипт, внедрённый в страницу, не исполнится. Nonce у каждого ответа свой, поэтому `index.html` уходит с `no-cache` и без валидаторов кэша — ни из кэша, ни ответом 304; файлы `/assets/` с хэшем в имени — с долгим кэшем, а недостающий там — 404, не `index.html`. Ответы статики несут `X-Content-Type-Options: nosniff`, `Referrer-Policy: same-origin` и `X-Robots-Tag: noindex`, а тип файла — из `mime.types` nginx: под `nosniff` скрипт с чужим типом браузер не исполнит.
- **Предел прокси** — `worker_connections` (MEC-CONNECTION-LIMITS).
- **`make e2e`** гоняет тесты веб-слоя в Chromium через прокси стенда, поднятого `make up`, профилем e2e программы выдержки — `make load PROFILE=e2e` (MEC-WEB, раздел «e2e»); в CI это задание `web-e2e` (MEC-REPOSITORY). `make demo` поднимает за тем же прокси всю систему для ручной проверки — профиль demo той же программы (PRA-ENG-SOAK-SCENARIO).
