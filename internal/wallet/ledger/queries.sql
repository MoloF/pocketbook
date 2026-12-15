-- name: FindAccountID :one
SELECT id
FROM wallet.accounts
WHERE brand_id = $1 AND owner_id = $2 AND kind = $3 AND currency = $4;

-- Two operations may create the same account at once: the second waits for
-- the transaction of the first to end and then inserts nothing.
-- name: CreateAccount :exec
INSERT INTO wallet.accounts (brand_id, owner_id, kind, currency, allow_negative)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (brand_id, owner_id, kind, currency) DO NOTHING;

-- ORDER BY decides the order the rows are locked in: PostgreSQL locks them
-- as the sorted result is produced. NO KEY UPDATE is the lock an update of
-- balance takes anyway; a plain FOR UPDATE would also hold back the
-- foreign-key checks of the entries inserted for the account.
-- name: LockAccounts :many
SELECT id, balance
FROM wallet.accounts
WHERE id = ANY(sqlc.arg(ids)::bigint[])
ORDER BY id
FOR NO KEY UPDATE;

-- The unique indexes of the table decide whether the operation is new. When
-- the key is taken, or the bet already has an operation that closed its
-- hold, nothing is inserted and no row comes back: that is an answer, not
-- an SQL error. A conflicting row that another transaction has not
-- committed yet is waited for.
-- name: InsertTx :one
INSERT INTO wallet.ledger_tx (id, idempotency_key, kind, bet_id)
VALUES ($1, $2, $3, $4)
ON CONFLICT DO NOTHING
RETURNING created_at;

-- name: FindTxByKey :one
SELECT id, kind, created_at
FROM wallet.ledger_tx
WHERE idempotency_key = $1;

-- In the order they were inserted: the debit entry of a transfer, then its
-- credit entry.
-- name: ListTxEntries :many
SELECT account_id, amount
FROM wallet.ledger_entries
WHERE tx_id = $1
ORDER BY id;

-- name: BetHasOperation :one
SELECT EXISTS (
  SELECT 1
  FROM wallet.ledger_tx
  WHERE bet_id = sqlc.arg(bet_id)
    AND kind = ANY(sqlc.arg(kinds)::text[])
);

-- What the operations of a bet have moved to the given accounts so far,
-- what they took back counted as negative.
-- name: SumEntriesOfBet :one
SELECT coalesce(sum(e.amount), 0)::numeric AS total
FROM wallet.ledger_tx AS t
JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
WHERE t.bet_id = sqlc.arg(bet_id)
  AND t.kind = ANY(sqlc.arg(kinds)::text[])
  AND e.account_id = ANY(sqlc.arg(account_ids)::bigint[]);

-- The check and the debit are one command, so nothing can change the
-- balance between them. Every change of a balance adds one to the version of
-- the account.
-- name: DebitAccount :execrows
UPDATE wallet.accounts
SET balance = balance - sqlc.arg(amount), version = version + 1
WHERE id = sqlc.arg(id)
  AND (allow_negative OR balance >= sqlc.arg(amount));

-- name: CreditAccount :execrows
UPDATE wallet.accounts
SET balance = balance + sqlc.arg(amount), version = version + 1
WHERE id = sqlc.arg(id);

-- The cash and the hold accounts of a player, in every currency or in one,
-- found through the unique index of the accounts, whose first two columns
-- are the brand and the owner.
-- name: ListBalanceAccounts :many
SELECT kind, currency, balance, version
FROM wallet.accounts
WHERE brand_id = sqlc.arg(brand_id)
  AND owner_id = sqlc.arg(owner_id)
  AND kind = ANY(sqlc.arg(kinds)::text[])
  AND (sqlc.narg(currency)::text IS NULL OR currency = sqlc.narg(currency)::text)
ORDER BY currency, kind;

-- Both entries of a transfer in one command, the same amount with opposite
-- signs: a transfer cannot get one entry without the other, and its entries
-- sum to zero.
-- name: InsertEntries :exec
INSERT INTO wallet.ledger_entries (tx_id, account_id, amount)
VALUES
  (sqlc.arg(tx_id), sqlc.arg(debit_account_id), -sqlc.arg(amount)::numeric),
  (sqlc.arg(tx_id), sqlc.arg(credit_account_id), sqlc.arg(amount)::numeric);

-- Reconciliation, the first of its three queries. Each of them reads the
-- whole ledger and changes nothing.
--
-- Operations whose entries break a rule: they do not sum to zero, there is a
-- single one, they lie on accounts of more than one currency or of more than
-- one brand, or there are none at all. Only an operation of a kind named in
-- the argument may have no entries: a resettlement or a void that changed
-- nothing.
-- The currency and the brand of an entry are those of its account; the house
-- accounts belong to a brand too, so a sound operation has one of each.
-- name: CountBrokenOperations :one
SELECT count(*)
FROM (
  SELECT t.id
  FROM wallet.ledger_tx AS t
  LEFT JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
  LEFT JOIN wallet.accounts AS a ON a.id = e.account_id
  GROUP BY t.id
  HAVING coalesce(sum(e.amount), 0) <> 0
      OR count(e.id) = 1
      OR (count(e.id) = 0 AND NOT t.kind = ANY(sqlc.arg(kinds_without_entries)::text[]))
      OR count(DISTINCT a.currency) > 1
      OR count(DISTINCT a.brand_id) > 1
) AS broken;

-- Reconciliation: accounts whose balance column is wrong. The balance of an
-- account of a player is the sum of its entries. A house account keeps no
-- balance: its column stays zero whatever its entries sum to.
-- name: CountBrokenBalances :one
SELECT count(*)
FROM (
  SELECT a.id
  FROM wallet.accounts AS a
  LEFT JOIN wallet.ledger_entries AS e ON e.account_id = a.id
  GROUP BY a.id
  HAVING (a.owner_id <> sqlc.arg(house_owner_id)::uuid AND a.balance <> coalesce(sum(e.amount), 0))
      OR (a.owner_id = sqlc.arg(house_owner_id)::uuid AND a.balance <> 0)
) AS broken;

-- Reconciliation: currencies whose entries do not sum to zero. All entries
-- together would prove nothing: ten too many in one currency and ten too few
-- in another cancel out.
-- name: CountUnbalancedCurrencies :one
SELECT count(*)
FROM (
  SELECT a.currency
  FROM wallet.ledger_entries AS e
  JOIN wallet.accounts AS a ON a.id = e.account_id
  GROUP BY a.currency
  HAVING sum(e.amount) <> 0
) AS unbalanced;

-- The operations of a bet whose entries lie on the accounts of its player
-- in the brand, the cash, the hold and the debt, the newest first, after the
-- last one of the page before: the ids are UUID v7, made in the order of
-- time. Found by the index of the operations of a bet, a handful of them. An
-- operation that moved nothing for the player, a resettlement that changed
-- no payout, has no entry there and is left out.
-- name: ListBetOperations :many
SELECT DISTINCT t.id, t.kind, t.bet_id, t.idempotency_key, t.created_at
FROM wallet.ledger_tx AS t
JOIN wallet.ledger_entries AS e ON e.tx_id = t.id
JOIN wallet.accounts AS a ON a.id = e.account_id
WHERE t.bet_id = sqlc.arg(bet_id)
  AND a.brand_id = sqlc.arg(brand_id)
  AND a.owner_id = sqlc.arg(owner_id)
  AND a.kind IN ('cash', 'hold', 'debt')
  AND t.id < sqlc.arg(after_id)::uuid
ORDER BY t.id DESC
LIMIT sqlc.arg(page_size);

-- A page of the operations of a player of the brand, the newest first, by
-- its accounts, the cash, the hold and the debt in every currency, a few at
-- the most. Each account gives the first page_size of its own entries after
-- the last operation of the page before, read backwards from the index
-- ledger_entries_account_tx_idx, so no account is read past a page whatever
-- its history; the union of them, an operation counted once, is cut to the
-- page.
--
-- The page is right only while an operation writes one entry at the most
-- on each account of a player: then the first page_size entries of an
-- account are page_size operations, and every operation of the page is
-- among the entries read. An operation with two entries on one account
-- would take two places of that account, and a newer operation of the
-- player could fall out of the page unseen. Every operation of the ledger
-- keeps to it, and TestAnOperationWritesOneEntryAnAccountOfAPlayer fails
-- for one that does not, a new kind of operation included.
-- name: ListPlayerOperations :many
SELECT t.id, t.kind, t.bet_id, t.idempotency_key, t.created_at
FROM (
  SELECT DISTINCT page.tx_id
  FROM wallet.accounts AS a
  CROSS JOIN LATERAL (
    SELECT e.tx_id
    FROM wallet.ledger_entries AS e
    WHERE e.account_id = a.id
      AND e.tx_id < sqlc.arg(after_id)::uuid
    ORDER BY e.tx_id DESC
    LIMIT sqlc.arg(page_size)
  ) AS page
  WHERE a.brand_id = sqlc.arg(brand_id)
    AND a.owner_id = sqlc.arg(owner_id)
    AND a.kind IN ('cash', 'hold', 'debt')
  ORDER BY page.tx_id DESC
  LIMIT sqlc.arg(page_size)
) AS ids
JOIN wallet.ledger_tx AS t ON t.id = ids.tx_id
ORDER BY t.id DESC;

-- The entries of the operations on the accounts of a player of a brand,
-- the cash, the hold and the debt, in the order they were inserted.
-- name: ListOwnerEntries :many
SELECT e.tx_id, a.kind, a.currency, e.amount
FROM wallet.ledger_entries AS e
JOIN wallet.accounts AS a ON a.id = e.account_id
WHERE e.tx_id = ANY(sqlc.arg(tx_ids)::uuid[])
  AND a.brand_id = sqlc.arg(brand_id)
  AND a.owner_id = sqlc.arg(owner_id)
  AND a.kind IN ('cash', 'hold', 'debt')
ORDER BY e.id;
