---
id: MEC-BFF
class: canon
tier: 2
title: "BFF и доступ"
parent: DOM-EDGE
owner: molof
reviewed: 2026-12-09
links:
  depends_on: [MEC-ARCH-RULES, MEC-CONTRACTS]
---

# BFF и доступ

BFF единственное место, где есть понятия «пользователь», «роль» и «право». Вход и роли ведёт Keycloak: у него разрешительная лицензия, а бренды ложатся на его Organizations.

## Почему Keycloak

| Вариант | Лицензия, язык | Мультитенантность | Вывод |
| --- | --- | --- | --- |
| [Keycloak](https://www.keycloak.org/2026/07/keycloak-2670-released) | Apache 2.0, Java | Realms и Organizations внутри realm; с версии 26.7 права администрирования выдаются на отдельную организацию | Выбран |
| Zitadel | AGPL-3.0 с версии 3, Go | Organizations лежат в основе модели | Сильная альтернатива для B2B; AGPL ограничивает использование |
| Ory (Kratos, Hydra, Keto) | Apache 2.0, Go | В открытой версии нет | Headless: экраны входа пишутся самостоятельно, для проекта лишняя работа |
| authentik | MIT, Python | Нет | Не подходит под бренды |

Источники сравнения: [обзор Authgear](https://www.authgear.com/post/top-open-source-auth0-alternatives/), [обзор devhandbook](https://devhandbook.io/blog/2026-08-08-self-hosted-auth-sso-showdown/), [релиз Keycloak 26.7](https://www.keycloak.org/2026/07/keycloak-2670-released). На декабрь 2026.

## Как устроен доступ

- Keycloak выпускает JWT. BFF проверяет подпись по ключам JWKS, которые держит в памяти, срок и аудиторию. На горячем пути обращений к Keycloak нет.
- Роли: `player`, `support`, `finance`, `admin`. Права описаны в BFF таблицей «роль → разрешённые операции» и проверяются middleware до вызова сервиса.
- Бренд: организация в Keycloak попадает в токен, BFF кладёт `brand_id` в каждый gRPC-вызов. Доменный сервис фильтрует данные по `brand_id`, но не решает, кому что можно видеть.
- Доменные сервисы доверяют BFF. Доверие подкреплено сетью: NetworkPolicy пускает к их gRPC только BFF.
- BFF не содержит бизнес-правил. Он проверяет доступ, собирает данные, вызывает сервис и возвращает его ответ. Правила приёма ставки живут в wallet-service.

## Что лежит в Redis у BFF

- Индекс каталога событий, который собирает line-service.
- Счётчики лимита запросов.

Баланс BFF не кэширует: кэш пришлось бы сбрасывать по событиям, а Kafka в BFF нет. Баланс приходит в ответе денежной операции, по запросу `GetBalance` в wallet-service и пушем от realtime-service.

Текущие коэффициенты в Redis не кладутся и через BFF не идут: их держит в памяти и рассылает realtime-service.

## REST

| Метод и путь | Кто может | Что делает |
| --- | --- | --- |
| `GET /catalog/events`, `GET /catalog/events/{id}` | Любой с токеном | Каталог событий и рынков из Redis |
| `POST /bets` | player | Приём ставки; заголовок `Idempotency-Key` обязателен |
| `GET /bets`, `GET /bets/{id}` | player свои; support любые в бренде | История и статус ставки |
| `GET /balance` | player | Баланс из wallet-service |
| `POST /deposits` | player, только в dev-профиле | Тестовое пополнение |
| `POST /me/profile`, `GET /me`, `DELETE /me` | player | Профиль в player-service; удаление уничтожает ключ шифрования |
| `POST /me/kyc` | player | Заглушка KYC |
| `POST /realtime/ticket` | player | Билет на 30 секунд для realtime-service |
| `POST /admin/bets/{id}/void` | finance, admin | Возврат ставки |

Запрос без токена получает 401, без права 403, сверх лимита 429. Методы gRPC, которые вызывает BFF, перечислены в MEC-CONTRACTS. В тестовом стенде два бренда в Keycloak.
