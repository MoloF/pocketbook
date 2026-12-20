---
id: MEC-INFRA-KIND
rev: 3
class: canon
tier: 2
title: "Стенд kind"
parent: DOM-PLATFORM
owner: molof
reviewed: 2026-12-19
links:
  depends_on: [MEC-INFRA]
---

# Стенд kind

Полный стенд в kind, каким его строит `make infra-up`. Зачем он рядом со стендом compose — MEC-INFRA; почему три слоя и файлы compose — ADR-100027; почему Strimzi, CloudNativePG и пользователь Kafka на сервис — ADR-100028.

Кластер — один узел kind v0.33.0, образ `kindest/node` v1.37.0 по дайджесту. kubeconfig пишется в `infra/envs/local/01-platform/kubeconfig`, `~/.kube/config` не трогается. Состояния Terraform — локальные файлы слоёв вне git, в них пароли стенда. Terraform 1.17.3; версии провайдеров и чартов закреплены, контрольные суммы провайдеров — в `.terraform.lock.hcl` каждого слоя.

## Слои

| Слой | Что в нём |
| --- | --- |
| `01-platform` | Кластер с портами хоста; пространства имён `operators`, `data`, `observability`, `pocketbook` с квотой и LimitRange; в `operators` — Strimzi (чарт 1.4.0, Kafka 4.4.0) и CloudNativePG (чарт 0.30.0, оператор 1.31.0), файл `operators.tf` |
| `02-data` | В `data` — Kafka, PostgreSQL, PgBouncer, Redis, Keycloak; в `observability` — kube-prometheus-stack 96.8.2 (Prometheus с оператором, Alertmanager, kube-state-metrics, Grafana), Loki, Tempo, OpenTelemetry Collector |
| `03-workloads` | Топики и пользователи Kafka в `data`; в `pocketbook` — Secrets процессов, девять релизов чарта `deploy/helm/service` (семь сервисов Go, сервер сайта, `web-proxy`) и NetworkPolicy (`network.tf`); с части 13b — алерты и дашборды |

Отдельный слой нужен кастомным ресурсам: Terraform планирует манифест `Kafka`, `Cluster` или `KafkaTopic`, только когда его CRD уже есть в кластере, а CRD приносят операторы слоя 01. Провайдер же может брать настройки из ресурса того же apply: слой 01 так настраивает kubernetes и helm от кластера, который сам создаёт. Третий слой отделён от второго ещё и `make migrate`: сервисы стартуют на готовых схемах. Слой читает имена и адреса из состояния предыдущего (`terraform_remote_state`) и без него не планируется.

## Таблица стенда

`infra/stand.yaml` — одна таблица стенда: квота и наибольший контейнер пространства имён; requests и limits каждого контейнера, наибольшее число реплик и порты процессов; топики Kafka, пользователи с их топиками и группами, квоты; соединения PostgreSQL и лимиты ролей. Terraform читает её `yamldecode`, тесты `pkg/standtest` — без кластера; каждое число записано один раз.

## Порты хоста

Те же порты, что у стенда compose, из `.env`, на `127.0.0.1`; `extraPortMappings` kind ведут каждый на NodePort узла.

| Что | Порт хоста | NodePort |
| --- | --- | --- |
| `web-proxy` | 8000, `WEB_PROXY_PORT` | 30800 |
| Keycloak | 8080, `KEYCLOAK_PORT` | 30080 |
| Grafana | 3000, `GRAFANA_PORT` | 30300 |
| Prometheus | 9090, `PROMETHEUS_PORT` | 30090 |
| Alertmanager | 9093, `ALERTMANAGER_PORT`, только у kind (DEC-100221) | 30093 |
| PostgreSQL | 5432, `POSTGRES_PORT`: `make migrate` и учётная запись стенда | 30432 |

Порты узел получает при создании: другой порт — это `make infra-down` и `make infra-up`.

## Пространства имён

`operators` — операторы, `data` — Kafka, PostgreSQL, PgBouncer, Redis и Keycloak, `observability` — наблюдаемость, `pocketbook` — процессы проекта. В каждом — ResourceQuota `budget` на requests и limits CPU и памяти и LimitRange `containers`: контейнер без своих ресурсов получает requests 50m и 64Mi и limits 250m и 128Mi; больше наибольшего контейнера пространства не может ни один (DEC-100157, DEC-100221).

| Пространство | requests CPU, память | limits CPU, память | Наибольший контейнер |
| --- | --- | --- | --- |
| `operators` | 250m, 1Gi | 2, 1536Mi | 500m, 384Mi |
| `data` | 1, 4Gi | 8, 6Gi | 2, 2Gi |
| `observability` | 750m, 3Gi | 8, 5Gi | 1200m, 1152Mi |
| `pocketbook` | 2500m, 3Gi | 12, 5Gi | 2, 768Mi |

Квота вмещает строки таблицы при наибольшем числе реплик — у wallet-service их четыре — и ещё один под крупнейшего Deployment, который при выкатке поднимает новый под раньше, чем гасит старый (`rolls`). У StatefulSet и Job такого запаса нет: второй одновременный Job k6 (часть 13c) квота не пустит.

Ресурсы каждого контейнера — строки таблицы, у операторов и наблюдаемости тоже. Grafana получает 50m и 192Mi, до 1 CPU и 384Mi: с половиной ядра она не успевала пройти первые миграции до пробы живости. PostgreSQL получает 768Mi, до 2Gi: сверка раз в минуту читает весь ledger с индексами (MEC-LEDGER-RECONCILE), около 0,7 МиБ на тысячу ставок, и с лимитом 1Gi каждая проверка упиралась в него и перечитывала ledger с диска; 2Gi вмещают ledger примерно до 1,6 млн ставок. `local-path-provisioner` kind ресурсов не задаёт, и проверка стенда считает `local-path-storage` системным, как `kube-system` (DEC-100221).

## Kafka

Strimzi держит в `data` кластер `kafka` из одного узла KRaft: пул `dual-role`, контроллер и брокер сразу, как брокер compose (DEC-100156, ADR-100028). Kafka 4.4.0, куча 768m. Данные — на томе 5Gi, а не на диске пода: сценарий отказа, который удаляет под брокера, ждёт назад каждую подтверждённую запись.

- Слушатель клиентов один — `scram` на 9092 внутри кластера, SCRAM-SHA-512 без TLS: без пользователя и пароля брокер не пускает. Свой TLS-слушатель Strimzi держит для себя.
- Авторизатор `simple`: пользователь делает только то, что разрешают ACL его `KafkaUser`.
- Авто-создание топиков выключено; фактор репликации и `min.insync.replicas` — 1; `group.initial.rebalance.delay.ms` 0.
- Записи с политикой delete живут 6 часов, сегмент закрывается раз в час, как у брокера compose (MEC-INFRA).

Топики — `KafkaTopic` по таблице: те же 15, что у `deploy/compose/kafka/topics.sh`, по 12 партиций, с теми же политиками и сжатием (MEC-KAFKA).

Пользователи — `KafkaUser` SCRAM-SHA-512 на каждый сервис с Kafka (`feed-simulator`, `line`, `wallet`, `settlement`, `player`, `realtime`) и `stand` для проверок и прогонов. Они живут в `data`, рядом с брокером: user operator Strimzi 1.4 по умолчанию не смотрит в другое пространство имён (DEC-100221). Пароль генерирует Terraform (`random_password`) и кладёт одно значение в Secret `kafka-user-<имя>` в `data`, для оператора, и в Secret процесса в `pocketbook`; в `.env` паролей Kafka нет. Процесс получает `<SERVICE>_KAFKA_SASL_USERNAME` и `<SERVICE>_KAFKA_SASL_PASSWORD`; без них клиенты `pkg/kafkax` говорят PLAINTEXT, как на compose.

- ACL — по таблице. Топики своих событий и DLQ того, что сервис читает, — `Write` и `Describe`; свои топики для чтения — `Read` и `Describe`; свои группы — `Read`, по имени или по префиксу группы, имя которой придумывается на старте. Чужой топик отвечает `TOPIC_AUTHORIZATION_FAILED`.
- `stand` читает каждый топик таблицы по имени, с `DescribeConfigs`, и видит группы остальных (`Describe`). Шаблона `*` нет ни у кого.
- Квоты у всех одни: запись 4 МиБ/с, чтение 8 МиБ/с, 50% времени потоков запросов брокера — стартовые значения с запасом, пока их не измерит прогон на пределе стенда.

## PostgreSQL

CloudNativePG держит в `data` кластер `postgres`: один инстанс PostgreSQL 19.0, образ проекта CloudNativePG по дайджесту, том 5Gi. Параметры — как у compose: `fsync=off` с первого старта (DEC-100101), `max_connections` 100, `superuser_reserved_connections` 3. Service `postgres` ведёт на primary: PgBouncer находит его под именем compose, хост — через NodePort.

- Роли `wallet` (схемы `wallet` и `bet`), `settlement` и `player` — управляемые роли оператора с паролем из `.env` и `CONNECTION LIMIT` 48, 12 и 7 (MEC-CONNECTION-LIMITS). Схемы и `search_path` на схему сервиса создаёт SQL после инициализации, как `init.sh` compose. Оператор выполняет его один раз: роль, добавленная к живому стенду, получит вход и лимит, а схему — только с новым инстансом.
- Учётная запись стенда — роль `POSTGRES_USER` из `.env`, на стенде `pocketbook`: те же строки `.env` годятся обоим стендам (DEC-100221). Она только читает: `pg_read_all_data`, не суперпользователь, `CONNECTION LIMIT` 2 (DEC-100157). Оператор создаёт базу её владельцем, и SQL после инициализации отдаёт базу `postgres`.
- CloudNativePG 1.31 отбирает `CONNECT` у `PUBLIC`: каждой из четырёх ролей он выдан по имени. Сумма лимитов ролей — 69 из 97 соединений, оставшихся после резерва суперпользователя, которым входит оператор.
- Роли оператора `streaming_replica` и `cnpg_metrics_exporter` входят без лимита, и проверка стенда пропускает их по имени: первая входит только по сертификату оператора, вторая — только через локальный сокет, по peer. Паролем ни в одну не войти.

## PgBouncer, Redis и Keycloak

Модуль `compose-service` запускает контейнер стенда compose: тот же образ, файлы `deploy/compose` в ConfigMap по путям compose, пароли из `.env` в Secret, одна реплика за Service своего имени (DEC-100156). Старый под гаснет раньше, чем стартует новый; изменённый файл или пароль перезапускает под. Свой ServiceAccount без токена, пользователь по номеру, корень только для чтения, кроме Keycloak.

- **PgBouncer** — образ DEC-100108 с `pgbouncer.ini`, `pg_hba.conf` и `start.sh`: те же алиасы, пользователи и лимиты (MEC-CONNECTION-LIMITS). Пользователь 998. Перед остановкой под шлёт ему SIGINT, как `stop_signal` compose: по SIGTERM он ждал бы ухода всех клиентов.
- **Redis** — `redis:8.12.2` с `redis.conf`, `users.acl` и `start.sh` (MEC-INFRA-REDIS), пользователь 999.
- **Keycloak** — `quay.io/keycloak/keycloak:26.8.2`, `start-dev --import-realm` с realm compose. Браузер ходит через порт хоста, и `KC_HOSTNAME` — `http://localhost:8080`: издатель токенов тот же, что на compose. Сервисы ходят по Service `keycloak` — обратный канал, — и `KC_HOSTNAME_BACKCHANNEL_DYNAMIC=true` велит отвечать там под адресом запроса. BFF берёт издателя и адреса входа и выхода от порта хоста, ключи, токены и admin API — по Service. Режим разработки пишет базу и сборку в каталог образа, поэтому корень Keycloak доступен для записи.

## Наблюдаемость

- **kube-prometheus-stack.** Prometheus хранит ряды 6 часов — столько же, сколько брокер хранит записи, — опрашивает и вычисляет правила раз в 5 с, как на compose, и берёт все ServiceMonitor, PodMonitor и правила кластера. Правила чарта выключены: они для кластера многих узлов. Не опрашиваются node-exporter — метрики узла это метрики хоста, — etcd, scheduler, controller-manager и kube-proxy: в kind они слушают только `127.0.0.1` узла, и «Сервис недоступен» части 13b срабатывал бы на них ложно; API-сервер и CoreDNS не нужны ни одному правилу и дашборду, а API-сервер дал бы десятки тысяч рядов. kubelet с cAdvisor опрашивается. Grafana берёт источники данных из файла compose. Service `prometheus`, `alertmanager` и `grafana` — NodePort на порты хоста.
- **Loki, Tempo и Collector** — Deployment тех же образов с файлами compose через `compose-service`, пользователь 10001.
- **Ограничитель памяти Collector.** Tail sampling держит спаны трассы до решения, и всплеск нагрузки вывел бы Collector за его лимит. Поверх файла compose kind кладёт `deploy/kind/otel-collector/memory-limiter.yaml`: `memory_limiter` первым в каждом конвейере отказывает в спанах на 80% лимита. Список процессоров второго файла заменяет список первого, поэтому конвейеры называют их снова; тест `pkg/standtest` держит их равными процессорам compose.

## Образы

Все образы собирает один `Dockerfile` в корне: цель `service` — сервис Go по `--build-arg SERVICE=<каталог cmd/>`, цели `site` и `web-proxy`. Базовые образы названы по дайджесту; Go — версии `go.mod`, Node — `web/.nvmrc`, nginx — стенда compose, и тест `pkg/standtest` это сверяет.

- **Сервис Go** — статический бинарник в `distroless/static`, пользователь nonroot 65532. Код контрактов и запросов sqlc генерирует `make` внутри сборки.
- **Сервер сайта** — Node 26.15.0, процесс — сам `node --max-old-space-size=256 server/main.ts`, и SIGTERM доходит до сервера. `NODE_ENV=production`: React работает production-сборкой (DEC-100222). Пользователь 1000.
- **`web-proxy`** — nginx 1.30.9 с `nginx.conf` compose, апстримами `deploy/kind/web-proxy/upstreams.conf` и сборкой back-office в образе (DEC-100207, MEC-WEB). Пользователь 101.

Пользователь задан номером: под, которому запрещён root, отличает от root только номер. Контекст сборки — список разрешённого в `.dockerignore`: закрыто всё, кроме исходников; заметка в корне или `.env` рядом с пакетом в образ не попадут, сгенерированный код, сборки и `node_modules` тоже.

Тег — `infra/image-tag.sh`: 12 знаков коммита, а если дерево отличается от коммита, ещё 12 знаков хэша дерева. Одни файлы дают один тег, а образ незакоммиченного кода не выдаёт себя за образ коммита. `make infra-images` собирает девять образов `pocketbook/<процесс>:<тег>` и кладёт их на узел `kind load`; эти образы кластер не скачивает (`imagePullPolicy: Never`). Когда слой 03 запустил новые, `make infra-up` удаляет образы стенда с другим тегом из Docker и с узла.

## Релизы

Процесс — релиз чарта `deploy/helm/service` со своим именем: Deployment, Service, ServiceAccount и ServiceMonitor; значения Terraform берёт из таблицы.

- ServiceAccount без токена: процесс не ходит в API кластера. Не root, корень только для чтения, без повышения прав и capabilities; каталоги для записи — `emptyDir`.
- requests и limits — строка таблицы; у сервиса Go `GOMEMLIMIT` — 80% лимита памяти: сборщик мусора берётся за работу раньше, чем ядро убьёт процесс за лимит.
- Порты — номера compose, Service публикует их под теми же номерами; процесс слушает `0.0.0.0` пода, а кто дойдёт, решают Service и NetworkPolicy.
- Готовность — `GET /healthz` служебного порта, живость — открытый порт: неготовый процесс ждёт то, что читает, и перезапуска не заслуживает.
- Секреты — из Secret `<процесс>-env`; хэш Secret в аннотации пода перезапускает поды при смене секрета. ServiceMonitor опрашивает `/metrics`; у прокси его нет.

Релиз выкатывается с лишним подом, а wallet-service — без него (`maxSurge` 0): PgBouncer держит место под соединения его реплик, и не больше. Реплики wallet-service — переменная `wallet_replicas` слоя 03, по умолчанию 1. Окружение процессов — как у программы выдержки на compose, с адресами кластера: BFF в профиле `dev`, с `BFF_IP_RATE_LIMIT_PER_SECOND` 1000, потому что k6 и игроки прогона входят с одного адреса пода, и с `BFF_TRUSTED_PROXIES` на сеть подов `10.244.0.0/16`; сайт — с `SITE_DEMO_DEPOSITS=true`. `web-proxy` ставится последним: nginx разрешает имена апстримов на старте и не стартует, если у имени нет адреса.

## Сеть

NetworkPolicy — `03-workloads/network.tf`. В `pocketbook` всё запрещено в обе стороны (`default-deny`); разрешено только написанное.

| К кому | Порт | От кого |
| --- | --- | --- |
| wallet-service, player-service | gRPC | BFF |
| BFF | HTTP API | `web-proxy`, сервер сайта |
| realtime-service, сервер сайта | HTTP | `web-proxy` |
| `web-proxy` | 8000 | все: туда ведёт порт хоста |
| каждый процесс, кроме прокси | служебный | Prometheus |

Наружу процесс ходит по портам: DNS в `kube-system`; процессы, которые зовёт, — по таблице выше; данные в `data`: wallet-service, settlement-service и player-service — PgBouncer 6432 и Kafka 9092, line-service — Kafka и Redis 6379, feed-simulator и realtime-service — Kafka, BFF — Redis и Keycloak 8080; сервис Go — Collector 4318 в `observability`. Job k6 (часть 13c) — только к `web-proxy`. К PostgreSQL ни один процесс не ходит: только через PgBouncer.

В `data` запрещён весь вход, выход открыт. Пускают:

- поды самого `data` (PgBouncer к PostgreSQL, операторы Kafka к брокеру), поды `operators` и Prometheus;
- к PgBouncer, Kafka, Redis и Keycloak — процессы `pocketbook`, которые ими пользуются, на порту каждого;
- к PostgreSQL на 5432 и Keycloak на 8080 — любой адрес, кроме сети подов (`ipBlock` 0.0.0.0/0 без `10.244.0.0/16`). Соединение с хоста через NodePort приходит с адреса узла, а не пода: `make migrate` доходит до PostgreSQL, браузер — до Keycloak, а под по этому правилу до PostgreSQL в обход PgBouncer не дойдёт.

В `operators` и `observability` политик нет. Пробы kubelet идут с узла, и NetworkPolicy их не останавливает. Сеть подов — kindnet; что правила действуют, доказывают зонды проверки стенда.

## Подъём и снос

`make infra-up`:

1. Отказ, если работает стенд compose: порты хоста и память общие. Если кластера нет — отказ, когда его помнит состояние слоя 01 (Docker сбросили; такое состояние снимает `make infra-down`) или когда занят порт стенда. Отказ, если на диске Docker меньше 3 ГиБ.
2. Слой 01.
3. Образы: тег, сборка, `kind load` — после слоя 01, потому что `kind load` нужен поднятый кластер.
4. Слой 02.
5. `make migrate MIGRATE_STAND=kind`: goose теми же строками `.env` через порт PostgreSQL хоста, мимо PgBouncer, как на compose; `brands.sql` — `psql` в поде инстанса суперпользователем через локальный сокет с `SET ROLE wallet`, одной транзакцией: права роли `wallet`, а пароль не попадает в командную строку.
6. Слой 03 с тегом образов, затем удаление образов с другим тегом.
7. kind видит кластер, узел Ready; `infra/check.sh`.

Слой — `terraform init` и `apply`. Повторный `make infra-up` ничего не меняет и возвращает 0.

`make infra-down` сначала удаляет кластер командой kind, затем в каждом слое, в обратном порядке, убирает из состояния всё, кроме записи кластера, уничтожает её с `-refresh=false` и удаляет копии состояния с паролями. Всё, что создали слои, живёт в кластере и уходит вместе с ним. Поресурсный снос 03 → 02 → 01 зависал: Helm удаляет оператор Prometheus вместе с Prometheus, а финализатор Prometheus снимает только этот оператор. Команда возвращает 0, только когда kind кластера не видит; второй вызов ничего не делает и тоже возвращает 0. Так же сносятся кластер, удалённый мимо Terraform, и стенд с потерянными состояниями.

## Проверка стенда

`infra/check.sh` — последний шаг `make infra-up`. Каждая проверка печатает строку, провалившаяся называет, что нашла, и скрипт идёт дальше: один прогон называет всё сломанное; код 0 — только когда прошли все. `kubectl` работает внутри узла kind, инструменты Kafka и PostgreSQL — в их подах. Проверки:

- поды стенда готовы и не перезапускались; у `kube-system` и `local-path-storage` — только готовность;
- у каждого контейнера вне системных пространств, init-контейнеры тоже, свои requests и limits CPU и памяти — не пустые и не значения LimitRange;
- в каждом из четырёх пространств есть ResourceQuota и LimitRange; у подов `pocketbook` нет токена API;
- под без имени процесса не доходит до gRPC wallet-service, под BFF доходит; под wallet-service доходит до PgBouncer и не доходит до PostgreSQL;
- PostgreSQL без `fsync`; у каждой роли со входом, кроме суперпользователя и двух ролей оператора, свой `CONNECTION LIMIT`;
- PgBouncer — `max_client_conn` и пулы алиасов — и Redis — `maxclients` и `maxmemory` — работают с числами файлов compose;
- у брокера топики таблицы с их партициями и политикой очистки; квоты пользователей Kafka — из таблицы; запись wallet-service в `feed.odds` отвергнута;
- каждая группа сервисов из таблицы стабильна и с участниками; короткие группы `line-restore-` и `stand-` не проверяются;
- через `127.0.0.1:8000` отвечают 200 страницы `brand-a.localhost`, `brand-b.localhost` и `bo.localhost`;
- игрок Brand A регистрируется, входит и читает баланс через `/api`; через 30 с outbox трёх сервисов пусты.

## Проверка без кластера

Тесты `pkg/standtest` читают таблицу, Terraform, чарт и `Dockerfile` и краснеют, когда топики таблицы расходятся с `topics.sh`; у топика событий не один писатель или пользователь называет топик, которого не называет код его сервиса; `GOMEMLIMIT` не ниже лимита памяти; requests пространства с лишним подом выкатки не помещаются в квоту; лимиты и схемы ролей расходятся с `init.sh`; апстрим прокси ведёт на порт, которого не публикует ни один релиз; базовые образы расходятся с `go.mod`, `web/.nvmrc` и nginx compose; пароль или секрет записан значением; срок и сегмент брокера расходятся с compose; ограничитель памяти Collector не первый в конвейере. Брокер testcontainers со SCRAM проверяет `pkg/kafkax`: с паролем работают производитель, потребитель, читатель и DLQ, без пароля каждый клиент сдаётся к сроку с ошибкой, а не зависает.

## Задание `kind` в CI

Задание `kind` (DEC-100155) идёт на каждом pull request и push в `main`, рядом со `stand`, на `ubuntu-26.04`, не дольше 75 мин. Оно освобождает диск раннера от предустановленных SDK — образам стенда нужно около 6 ГБ — и печатает модель процессора, `Host:`. Затем `make infra-up` дважды: первый до 25 мин, второй ничего не меняет и снова проходит проверку. Затем `make infra-smoke` — минута k6 через `web-proxy` по страницам обоих брендов и back-office без единого неудачного запроса — и `make infra-down` дважды. Провал печатает поды и события кластера. С части 13b задание ещё читает дашборды и правила через API и доводит тестовый алерт до Alertmanager. `make lint` проверяет Terraform трёх слоёв (`fmt -check`, `validate`, tflint) и чарт (`helm lint`).

## Числа

- Свежий `make infra-up` на ноутбуке — около 5 мин.
- В покое стенд занимает около 4,9 ГиБ памяти виртуальной машины Docker из 15,7 ГиБ.
- Лимиты с четырьмя репликами wallet-service — около 13 ГиБ: виртуальной машине нужно не меньше 13 ГиБ, лучше 15, и 3 ГБ свободного диска.
