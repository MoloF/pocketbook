# Glossary fixture

`make style` runs tools/codestyle with `-glossary` on this file. Each row of the
checked table names a declaration of the fixture packages but one: `Balance`,
which no package declares. The second table has another header, so its row is
not checked, though it names nothing in the code.

## Ledger

| Термин | Имя в коде | Каталог | Канон |
| --- | --- | --- | --- |
| Журнал | `Journal` | `testdata/codestyle/pkg/journal` | MEC-LEDGER |
| Записи журнала | `Journal.entries` | `testdata/codestyle/pkg/journal` | MEC-LEDGER |
| Книга | `Ledger` | `testdata/codestyle/pkg/ledger` | MEC-LEDGER |
| Проводка | `Ledger.post` | `testdata/codestyle/pkg/ledger` | MEC-LEDGER |
| Баланс | `Balance` | `testdata/codestyle/pkg/ledger` | MEC-LEDGER |

## Other terms

| Термин | Значение |
| --- | --- |
| Холд | `Hold`, a name the code does not have |
