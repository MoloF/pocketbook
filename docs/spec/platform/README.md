---
id: DOM-PLATFORM
rev: 6
class: canon
tier: 1
title: "Платформа"
parent: DOM-POCKETBOOK
owner: molof
reviewed: 2026-12-09
---

# Платформа

То, на чём стоят все сервисы: раскладка репозитория, общие пакеты, телеметрия и стенды. Нормы работы над кодом — PRA-ENG-WORKFLOW и PRA-ENG-STABILITY.

| Механизм | О чём |
| --- | --- |
| MEC-REPOSITORY | Раскладка монорепозитория, библиотеки, команды `make` |
| MEC-PACKAGES | Общие пакеты `pkg/` и как их изменение доходит до всех сервисов |
| MEC-OBSERVABILITY | Трейсы, метрики, логи, выборка, дашборды и алерты |
| MEC-OBSERVABILITY-PROFILES | Непрерывное профилирование сервисов Go в Pyroscope: что профилируется, как профили уходят, где они и их цена |
| MEC-INFRA | docker-compose для разработки и Terraform с kind для полного стенда |
| MEC-INFRA-KIND | Стенд kind: слои Terraform, порты, ресурсы и квоты, пользователи Kafka, роли PostgreSQL, сеть, подъём, снос и проверка стенда |
| MEC-INFRA-REDIS | Общий Redis стенда: пределы, пользователи ACL и права, память словаря названий и их проверка |
| MEC-CONNECTION-LIMITS | Лимиты соединений PostgreSQL каждой роли на каждом слое и их проверка |
| MEC-GLOSSARY | Словарь: термин спеки, имя в коде, его каталог и документ канона |
