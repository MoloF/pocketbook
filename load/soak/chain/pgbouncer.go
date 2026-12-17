package chain

import (
	"fmt"
	"slices"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// PoolsToWatch returns the PgBouncer pools a run's connection strings lead
// to: the service's two, and, when the profile places bets, its third,
// settlement-service's, player-service's and the harness's own. Two strings
// that lead to one pool watch it once.
func PoolsToWatch(cfg Config, p profile.Profile) ([]measure.PoolKey, error) {
	if cfg.StatsDSN == "" {
		return nil, fmt.Errorf("profile %s judges the waits in PgBouncer and %s is not set: `make load` takes it from .env", p.Name, measure.StatsDSNVariable)
	}
	var pools []measure.PoolKey
	for _, use := range []struct {
		dsn, variable string
	}{
		{cfg.ServiceDSN, ServiceDSNVariable},
		{cfg.WorkerDSN, WorkerDSNVariable},
		{cfg.WalletSettlementDSN, WalletSettlementDSNVariable},
		{cfg.SettlementDSN, SettlementDSNVariable},
		{cfg.PlayerDSN, PlayerDSNVariable},
		{cfg.LoadDSN, LoadDSNVariable},
	} {
		withBets := use.variable == LoadDSNVariable || use.variable == WalletSettlementDSNVariable ||
			use.variable == SettlementDSNVariable || use.variable == PlayerDSNVariable
		if use.dsn == "" || (withBets && p.BetRate == 0) {
			continue
		}
		pool, err := measure.ExpectedPool(use.dsn, use.variable)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(pools, pool) {
			pools = append(pools, pool)
		}
	}
	if len(pools) == 0 {
		return nil, fmt.Errorf("profile %s judges the waits in PgBouncer and no connection string of the run leads there", p.Name)
	}
	return pools, nil
}
