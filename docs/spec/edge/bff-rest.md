---
id: MEC-BFF-REST
rev: 7
class: canon
tier: 2
title: "REST BFF"
parent: DOM-EDGE
owner: molof
reviewed: 2026-12-13
links:
  depends_on: [MEC-BFF, MEC-CONTRACTS]
---

# REST BFF

Маршруты BFF, кто может их вызывать, названия для истории ставок, маршруты игрока, сессия браузера, back-office и коды ответа. Как BFF проверяет токен, роль и бренд, в каком порядке идут проверки, что он держит в Redis, а также realm стенда и значения по умолчанию описывает MEC-BFF. Решения BFF и отвергнутые варианты записаны в ADR-100016.

## REST

| Метод и путь | Кто может | Что делает | Этап |
| --- | --- | --- | --- |
| `GET /catalog/events`, `GET /catalog/events/{id}` | Любой с токеном; без токена — с RM-100001 (DEC-100172) | Каталог событий и рынков из Redis | RM-0007 |
| `GET /catalog/selections?ids=` | Как каталог: любой с токеном и без токена (DEC-100164, DEC-100172) | Названия исходов и их матчей для истории ставок, из словаря в Redis (раздел «Названия для истории») | RM-100001 |
| `POST /bets` | player | Приём ставки; заголовок `Idempotency-Key` обязателен; `refuse_higher_odds` — отказ и при выросшем коэффициенте (DEC-100167) | RM-0007 |
| `GET /bets`, `GET /bets/{id}` | player свои; support, finance и admin любые в бренде (DEC-100173); root — в бренде `brand_id` (DEC-100193) | История и статус ставки; фильтры статуса и периода с RM-100001 (DEC-100169) | RM-0007 |
| `GET /entries?bet_id=`, `GET /entries?player_id=` | player — по `bet_id` своей ставки; support, finance и admin — любой ставки и любого игрока бренда (DEC-100169, DEC-100173); root — в бренде `brand_id` | Операции ledger с проводками на счетах игрока (`ListEntries`, раздел «Back-office») | RM-100001 |
| `GET /balance` | player | Баланс из wallet-service | RM-0007 |
| `POST /deposits` | player, только в dev-профиле (`BFF_PROFILE=dev`) | Тестовое пополнение; заголовок `Idempotency-Key` обязателен | RM-0007 |
| `POST /realtime/ticket` | player | Билет на 30 секунд для realtime-service (MEC-REALTIME, «Билет») | RM-0007 |
| `POST /realtime/guest-ticket` | Без токена | Билет гостя бренда: `player_id` пуст (раздел «Сессия браузера») | RM-100001 |
| `POST /signup`, `POST /signin`, `POST /token/refresh` | Без токена | Регистрация, вход по почте, обновление токенов (раздел «Игрок») | RM-0010 |
| `GET /me`, `DELETE /me` | player | Свой профиль в player-service; удаление стирает игрока и его логин | RM-0010 |
| `PUT /me/limits` | player | Свои лимиты в player-service (`SetLimits`): дневной лимит ставок | RM-0010 |
| `POST /me/kyc` | player | Заглушка KYC | RM-0010 |
| `POST /admin/bets/{id}/void` | finance, admin, root | Возврат ставки своего бренда (`VoidBet`) | RM-0009 |
| `POST /admin/bets/{id}/settle` | finance, admin, root (DEC-100168) | Ручной расчёт ставки своего бренда (`SettleBetManually`) | RM-100001 |
| `GET /admin/players`, `POST /admin/players/search` | support, finance, admin, root (DEC-100173) | Игроки бренда без персональных данных (`ListPlayers`); поиск по почте в теле (`FindPlayer`) | RM-100001 |
| `GET /admin/brand` | support, finance, admin, root (DEC-100166, DEC-100173) | Настройки своего бренда (`GetBrand`) | RM-100001 |
| `PUT /admin/brand` | admin, root | Правка настроек своего бренда с прочитанной версией (`UpdateBrand`) | RM-100001 |
| `GET /admin/brands` | root (DEC-100193) | Бренды с настройками, из которых root выбирает свой (`ListBrands`, раздел «Back-office») | RM-100001 |
| `GET /brands/by-domain/{domain}` | Без токена (DEC-100172) | Публичные настройки бренда по домену (`GetPublicBrand`) | RM-100001 |
| `POST /session`, `POST /session/refresh`, `DELETE /session` | Без токена; проверка источника | Вход игрока, обновление токенов и выход с токенами в cookie (раздел «Сессия браузера») | RM-100001 |
| `GET /session` | Любой с токеном | Бренд, роли и срок токена запроса | RM-100001 |
| `GET /staff/login`, `GET /staff/callback` | Без токена | Вход сотрудника в back-office кодом с PKCE (раздел «Сессия браузера») | RM-100001 |

Маршрут появляется в BFF на своём этапе. Маршруты BFF — таблица `routeTable` в пакете `internal/bff/httpapi`: метод, путь, вид — с токеном, без токена или с необязательным токеном, — операция таблицы прав из `internal/bff/access` и нужна ли проверка источника. Из неё строится маршрутизатор, и других маршрутов нет; тесты обходят её (stage-11-site-and-backoffice/AC-100011). `GET /bets` листает страницами, параметры `page_size` и `page_token`, и фильтрует: `status` — `accepted`, `settled` или `voided`; `from` и `to` — время RFC 3339, ставки, принятые с `from` включительно до `to` не включительно (DEC-100169). Другой статус, время не RFC 3339 или `page_size` не число — 400; `GET /balance` принимает `currency`, пустая — все балансы игрока. Вне dev-профиля маршрута `POST /deposits` нет; профиль по умолчанию — `prod`, и BFF, запущенный без `BFF_PROFILE`, денег не раздаёт. Методы gRPC, которые вызывает BFF, перечислены в MEC-CONTRACTS.

Возврат ставки — `POST /admin/bets/{id}/void` без тела: BFF вызывает `VoidBet` с брендом сотрудника и пустым `player_id`, и кошелёк ищет ставку в этом бренде (MEC-CONTRACTS). Ответ — 200 и ставка после возврата; ставки нет или она другого бренда — 404, id не UUID — 400. Ключ `Idempotency-Key` возврату не нужен: защёлка `voided_at` ставится один раз, и повтор получает 200 со ставкой, какой её оставил первый возврат, а денег не двигает (MEC-BET-STATUS). Игроку и роли `support` маршрут отвечает 403.

### Back-office

Маршруты экранов back-office и настроек бренда (DEC-100166–DEC-100169, DEC-100173). BFF проверяет право и передаёт запрос сервису: правила живут в сервисах. Ответы `GET /admin/players`, `POST /admin/players/search`, `GET` и `PUT /admin/brand`, `GET /admin/brands` и `GET /brands/by-domain/{domain}` несут `Cache-Control: no-store`.

**Бренд root** (DEC-100192, DEC-100193). Девять маршрутов бренда — `GET /bets`, `GET /bets/{id}`, `GET /entries`, `POST /admin/bets/{id}/void`, `POST /admin/bets/{id}/settle`, `GET /admin/players`, `POST /admin/players/search`, `GET` и `PUT /admin/brand` — root вызывает с параметром запроса `brand_id`: там, где этот документ говорит о бренде сотрудника, у root это бренд из `brand_id`. BFF проверяет его после лимита запросов: нет или не UUID — 400 `BAD_REQUEST`, бренд без настроек в wallet-service — 404 `NOT_FOUND` (MEC-BFF, «Порядок проверок»). Токен не root с `brand_id` на этих маршрутах получает 403 `FORBIDDEN` ещё до лимита, даже со своим брендом, и BFF никого не вызывает: иначе запрос молча получил бы бренд токена.

- **`POST /admin/bets/{id}/settle`**: тело `{outcome}` — `win`, `lose` или `void`, другое — 400. BFF вызывает `SettleBetManually` с брендом сотрудника и пустым `player_id` (MEC-SETTLEMENT). Ответ — 200 и ставка с `manual_settlement_at`. Повтор с тем же исходом — 200 и та же ставка, деньги не двигаются; другой исход — 409 `ALREADY_SETTLED_MANUALLY`; возвращённая ставка — 409 `BET_VOIDED`; ставки нет или она другого бренда — 404, id не UUID — 400. Ключ `Idempotency-Key` не нужен: защёлка `manual_settlement_at` ставится один раз. Игроку и роли `support` — 403.
- **`GET /entries`**: ровно один из `bet_id` и `player_id`, иначе 400; `page_size` и `page_token` — как у `GET /bets`. Игрок называет только `bet_id` своей ставки — `player_id` от него 400, чужая ставка — 404. Сотрудник — любую ставку или любого игрока своего бренда; id владельца счетов дома — 400: дом не игрок (MEC-LEDGER). Ответ — 200 `{operations, next_page_token}`: операции новые первыми, у каждой вид, время, валюта, версия результата расчёта фида или 0, признак `manual` и проводки только на `cash`, `hold` и `debt` игрока.
- **`GET /admin/players`**: `page_size` — по умолчанию 20, не больше 100 — и `page_token`. Ответ — 200 `{players, next_page_token}`: живые игроки бренда с завершённой регистрацией, новые первыми, без персональных данных — полный `player_id`, маска `masked_id`, статус, валюта, KYC, лимиты (MEC-PII, PR-100397).
- **`POST /admin/players/search`**: тело `{email}` — почта только в теле, не в адресе, где её сохранил бы журнал прокси. player-service находит игрока по слепому индексу и пишет поиск в свой журнал с `sub` сотрудника и его сильнейшей ролью — `root`, затем `admin`, `finance`, `support` (PR-100397). Ответ — 200 `{player_id, player}` со сводкой игрока; никого — 404 `NOT_FOUND`.
- **`GET /admin/brand`** — 200 и настройки бренда сотрудника; бренд без настроек получает настройки конфигурации с `version` 0 (MEC-CONTRACTS). Root получает настройки, которые прочла проверка его бренда, без второго `GetBrand`.
- **`PUT /admin/brand`**: тело — настройки и `version`, которую сотрудник прочёл, 0 у бренда без настроек (DEC-100175). Ответ — 200 и настройки новой версии. Версия устарела — 409 `STALE_VERSION`, и экран перечитывает настройки; домен другого бренда — 409 `DOMAIN_TAKEN`; нарушенное правило — 400, в том числе `stake_max` выше `WALLET_STAKE_MAX` (PR-100398). Суммы — строки.
- **`GET /admin/brands`** — только root: `page_size` — по умолчанию 20, не больше 100 — и `page_token`. Ответ — 200 `{brands: [{brand_id, name, domain}], next_page_token}`: бренды с настройками в wallet-service, по id (`ListBrands`, MEC-CONTRACTS). Бренда без настроек в списке нет: root в нём не действует. `page_size` не число или чужой `page_token` — 400.
- **`GET /brands/by-domain/{domain}`** — без токена: публичные настройки бренда домена, как их отдаёт `GetPublicBrand` — без версии и только включённые валюты; что видит гость, решает wallet-service, а BFF ответ не меняет. Домен без бренда или бренд без настроек — 404 `NOT_FOUND`. Маршрут идёт слоями маршрутов без токена и ещё под своим пределом вызовов кошелька, `BFF_OPEN_WALLET_MAX_IN_FLIGHT` (MEC-BFF).

### Названия для истории

`GET /catalog/selections` отдаёт названия исходов ставок и их матчей и после того, как матч ушёл из каталога: словарь, который line-service пишет со сроком `LINE_NAMES_TTL` (MEC-LINE, DEC-100165, DEC-100174, PR-100386). Токен необязателен, как у каталога: с токеном запрос идёт слоями маршрута с токеном, без него — слоями маршрутов без токена (MEC-BFF).

- **Запрос**: `ids` — UUID исходов через запятую, в одном параметре `ids` или в нескольких. Повторы схлопываются по каноническому виду UUID, и после этого их не больше 100. Ни одного id, больше 100 или id не UUID — 400 `BAD_REQUEST`.
- **Ответ** — 200 `{"selections": {…}, "events": {…}}`. `selections` — по id исхода: `event_id`, `market_kind`, `market_parameter`, `selection_kind`, `selection_parameter`; `events` — по id матчей, которые эти исходы называют: `sport`, `league`, `home_team`, `away_team`, `starts_at`. Ключи — UUID в нижнем регистре, как бы id ни был записан в запросе; пустые поля опущены. Исхода, у которого названия нет — срок вышел или line-service его не писал, — в ответе нет, и это не `null`; так же нет матча без названия.
- BFF читает словарь двумя `MGET` друг за другом: названия исходов, затем их матчей. Redis не ответил — 503 `UNAVAILABLE`.

### Игрок

Маршруты игрока (RM-0010, MEC-PII) вызывают player-service (MEC-CONTRACTS). Ответы `/me`, `GET /session`, каталога и `GET /catalog/selections` — с токеном и без — и маршрутов без токена, отказы тоже, несут `Cache-Control: no-store`. Сотруднику `/me` отвечает 403.

- **`POST /signup`**: тело `{brand_id, full_name, email, currency, password}`, заголовок `Idempotency-Key` от 1 до 128 байт обязателен; пароль — от 8 символов и не больше 256 байт. Бренд, у которого нет организации в realm, — 400 до того, как что-то записано. Регистрация идёт сначала в базе, затем логин (DEC-100148): BFF даёт игроку новый `player_id`, UUID v7, и вызывает `Register`; заводит в realm пользователя — логин `player_id`, пароль, группа `players`, без почты и имён (MEC-PII); сразу записывает его id из `Location` в player-service (`RecordLogin`, PR-100324); делает его членом бренда и вызывает `FinishRegistration`. Ответ — 201 `{"profile"}`, у повтора и `login`. Логин не заведён или регистрация не завершена — 503 `SIGNUP_NOT_FINISHED`: игрок в базе не потерян, и повтор с тем же ключом и почтой находит его регистрацию и доводит логин. Повтор берёт логин по записанной связи, `/users/{id}`, без поиска, и даёт ему пароль повтора; поиск по имени со строкой WARN — только без связи (MEC-PII). Не вышло членство в бренде — тот же 503, логин остаётся без входа, и повтор его доводит (MEC-PII).
- **`POST /signin`**: тело `{brand_id, email, password}`. `FindPlayer` находит `player_id` по почте, realm выдаёт токены этому логину по паролю через клиент `pocketbook-bff-signin`. Ответ — 200 `{access_token, token_type, expires_in, refresh_token, refresh_expires_in}`: короткий токен доступа и долгий refresh-токен. Любой отказ — один 401 `UNAUTHENTICATED` с одним сообщением и одними шагами: чтение блокировки в Redis и один запрос в realm с паролем; у неизвестной почты и заблокированного входа — для логина, которого нет, и ответ realm не читается. Неверный пароль засчитывается: `BFF_SIGNIN_FAILURES_MAX` неверных за `BFF_SIGNIN_LOCKOUT` блокируют вход до конца этого срока от первого из них; удачный вход счёт сбрасывает. Redis не ответил — никто не заблокирован, сбой считает метрика. Realm отверг клиент BFF — 503 и строка error в логе, а не неверный пароль.
- **`POST /token/refresh`**: тело `{refresh_token}`. Realm обновляет токены через клиент, который выдал refresh-токен: `pocketbook-bff-staff`, если его называет `azp` токена, иначе `pocketbook-bff-signin` (DEC-100177); ответ — как у входа. Refresh-токен, который realm не принял, — 401, и игрок входит снова. Ротации refresh-токенов нет (`revokeRefreshToken` выключен): k6 делит токен между своими виртуальными пользователями, а ротация отвергла бы его после первого обновления.
- **`GET /me`** — 200 `{"profile"}`; **`PUT /me/limits`** — тело `{daily_stake}`, 200 `{"limits"}`; **`POST /me/kyc`** — тело `{document_number}`, 200 `{"kyc_status"}`.
- **`DELETE /me`**: сначала `Erase`, затем удаление пользователя в realm по связи, которую отдал `Erase`, без поиска (DEC-100142, PR-100324); связи нет — поиск по имени и строка WARN. При сбое остаётся логин, который ещё может войти и повторить запрос, а не стёртый игрок без входа. Ответ — 204. Удалить пользователя в realm не вышло — 503 `ACCOUNT_NOT_REMOVED`, повтор доводит удаление; пользователя уже нет (404 realm) — успех.

Отказ player-service BFF отдаёт по таблице MEC-CONTRACTS: 409, где `code` — причина из `ErrorInfo` (`PLAYER_EXISTS`, `EMAIL_TAKEN`, `PLAYER_ERASED`); `NOT_FOUND` — 404 `NOT_FOUND`; остальные статусы — как у кошелька ниже. Текст статуса идёт в лог только на 5xx. Известные пределы — в MEC-PII, раздел «Открыто».

### Сессия браузера

Маршруты браузера (MEC-WEB, DEC-100163, DEC-100177): токены живут в cookie HttpOnly, которые ставит и стирает BFF, а в теле ответа их нет. `POST /session`, `POST /session/refresh` и `DELETE /session` проходят проверку источника с токеном или без: иначе чужая страница могла бы войти в браузере своим игроком (MEC-BFF, «Порядок проверок»). Refresh-токен из cookie realm обновляет и закрывает через клиент, который его выдал: `pocketbook-bff-staff`, если его называет `azp` токена, иначе `pocketbook-bff-signin`; `azp` BFF читает без проверки подписи, подлог отвергает realm.

- **`POST /session`**: тело, шаги и отказы `POST /signin`. Ответ — 200 `{expires_in, refresh_expires_in}`, токены — в cookie `__Host-pb_access` и `__Secure-pb_refresh`.
- **`POST /session/refresh`**: refresh-токен из cookie. Ответ — как у входа, cookie новые. Нет cookie или realm не принял токен — 401 `UNAUTHENTICATED` и стёртые cookie: страница показывает форму входа.
- **`DELETE /session`**: выход в realm с refresh-токеном из cookie, затем стёртые cookie и 204; прежний refresh-токен realm с этих пор отвергает. Realm ответил `invalid_grant` — сессия уже кончилась, тоже 204. Realm не ответил — 503 `UNAVAILABLE`, cookie остаются, и повтор доводит выход: стёртые cookie без выхода оставили бы сессию жить срок refresh-токена.
- **`GET /session`** — 200 `{brand_id, roles, expires_at}`: бренд, роли и срок токена запроса, из заголовка или из cookie. Страница, которая токен не читает, узнаёт по нему роль и бренд (DEC-100173); почты и имени в ответе нет. У root `brand_id` пуст, а роли — `[root]`: бренд он называет в каждом запросе бренда (раздел «Back-office»).
- **`GET /staff/login`**: новые `state`, `nonce` и verifier в cookie `__Host-pb_pkce` и 302 в realm за кодом клиента `pocketbook-bff-staff` с PKCE S256.
- **`GET /staff/callback`**: обмен кода на токены с verifier из cookie. 400 `BAD_REQUEST` — нет cookie `__Host-pb_pkce`, чужой `state` или нет `code`; 401 `UNAUTHENTICATED` — realm не принял код или verifier, `nonce` ID-токена чужой, токен не принят BFF; 403 `FORBIDDEN` — нет роли `support`, `finance`, `admin` или `root`; realm не ответил на обмен — 503 `UNAVAILABLE`. Отказ после обмена кода — чужой `nonce`, непринятый токен, нет роли — сначала закрывает выданную сессию в realm, чтобы её refresh-токен не остался жить; не вышло — строка warn, ответ тот же. Cookie PKCE стирается при любом ответе. Успех — cookie сессии на хосте back-office и 302 на `/`.
- **`POST /realtime/guest-ticket`**: тело `{brand_id}`, UUID. Ответ — 200 `{ticket, expires_at}`: билет с пустым `player_id`, `session_exp` — через `BFF_GUEST_SESSION` (MEC-REALTIME, «Билет»). Бренд больше ничем не проверяется: билет гостя ничего бренда не открывает, и BFF никого не вызывает (DEC-100172). Не UUID — 400.

### Коды ответа

Суммы и коэффициенты в JSON — строки с десятичной записью, как в контрактах; число на их месте — 400.

Тело любого неуспешного ответа — JSON с полями `code` и `message`: код, по которому ветвится клиент, и сообщение для человека. Исключения — 404 и 405 маршрутизатора и 431 HTTP-сервера: их тело — обычный текст Go. Свои отказы BFF: 401 `UNAUTHENTICATED`, 403 `FORBIDDEN`, 403 `CSRF` — запрос по cookie не со страницы сайта или back-office (MEC-BFF, «Порядок проверок»), 429 `RATE_LIMITED`, 503 `OVERLOADED` сверх предела одновременных запросов, 413 `REQUEST_TOO_LARGE`, 400 `BAD_REQUEST`; каталог — 404 `NOT_FOUND` и 503 `UNAVAILABLE`; игрок — 503 `SIGNUP_NOT_FINISHED` и `ACCOUNT_NOT_REMOVED` (раздел «Игрок»); вход и сессия — 503 `UNAVAILABLE`, когда realm не ответил или отверг клиент BFF.

На ошибку кошелька BFF отвечает постоянным сообщением её кода. Текст статуса gRPC клиенту не уходит: в нём может оказаться адрес внутри кластера. В лог он попадает только на 5xx; на 4xx строка лога несёт метод и код, потому что в тексте `INVALID_ARGUMENT` кошелёк цитирует ввод клиента.

| Ответ wallet-service | REST | `code` |
| --- | --- | --- |
| Ставка принята | 201: ставка и баланс в её валюте | — |
| Другой успешный ответ | 200; билет, и гостя тоже, — `{"ticket", "expires_at"}` | — |
| Отказ по правилу | 422; при `ODDS_CHANGED` ещё `current_odds` | Код отказа из MEC-BET-PLACEMENT |
| `FAILED_PRECONDITION` | 422 | `IDEMPOTENCY_KEY_REUSED` |
| `ABORTED` | 409 | `IN_PROGRESS` |
| `INVALID_ARGUMENT` | 400 | `BAD_REQUEST` |
| `ABORTED`, `FAILED_PRECONDITION` или `ALREADY_EXISTS` с причиной в `ErrorInfo` домена `wallet.pocketbook` | 409 | Причина: `STALE_VERSION`, `DOMAIN_TAKEN`, `BET_VOIDED`, `ALREADY_SETTLED_MANUALLY` (MEC-CONTRACTS) |
| `NOT_FOUND` | 404: ставки нет, или она другого игрока или бренда | `NOT_FOUND` |
| `UNAVAILABLE`, в том числе кошелёк не отвечает | 503 | `UNAVAILABLE` |
| `DEADLINE_EXCEEDED`, в том числе вышел срок вызова BFF | 504 | `DEADLINE_EXCEEDED` |
| Любой другой статус | 500 | `INTERNAL` |

На 409 `IN_PROGRESS`, 503 и 504 клиент повторяет запрос с тем же ключом и получает ответ первого (MEC-IDEMPOTENCY). 409 с причиной кошелька — другое: это окончательный конфликт с состоянием того, что меняет запрос, и повтор того же запроса получит его снова. Правку бренда клиент делает заново с прочитанной версией, а ставку, рассчитанную вручную или возвращённую, оставляет как есть.
