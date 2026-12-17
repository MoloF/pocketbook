// Package ledger moves money between wallet-service's accounts. An
// operation is one wallet.ledger_tx row and its transfers' entries; a
// transfer is two entries of one amount with opposite signs, so money is
// never created or lost.
//
// It is the service's money module: domain rules with their own SQL, run in
// the caller's transaction, which it never commits or rolls back. It never
// imports the bets.
//
//	Deposit   house:deposits -> player:cash
//	Reserve   player:cash    -> player:hold
//	Release   player:hold    -> player:cash
//	Lose      player:hold    -> house:bets
//	Win       player:hold    -> house:bets (the stake), house:bets -> player:cash (the payout)
//	Resettle  house:bets     -> player:cash or back: the difference to what was paid
//	Void      house:bets     -> player:cash or back: the difference to the stake
//
// The caller's contract, the refusals, the keys and the lock order: MEC-LEDGER, MEC-LEDGER-RECONCILE.
package ledger
