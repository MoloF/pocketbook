---
id: DOM-PLAYER
class: canon
tier: 1
title: "Игрок"
parent: DOM-POCKETBOOK
owner: molof
reviewed: 2026-12-09
---

# Игрок

player-service владеет персональными данными, статусом и лимитами игрока. Остальные сервисы знают игрока по случайному `player_id` и получают его статус, валюту и лимиты событием `PlayerUpdated` без персональных данных (MEC-PROJECTIONS).

| Механизм | О чём |
| --- | --- |
| MEC-PII | Изоляция и шифрование полей, слепой индекс, crypto-shredding, аудит доступа, тест-канарейка |
