package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// The waits in PgBouncer. The service and the loads of the harness reach the
// database through PgBouncer, each through an alias of its own with a pool
// of server connections of its own. A client that has sent a query and has
// no server connection yet waits in PgBouncer, and the run judges how long:
// every sample reads SHOW POOLS from the console of statistics of PgBouncer,
// and the budget holds for every pool on its own.
//
// SHOW POOLS tells only of the clients waiting at the moment of a sample; a
// wait that began and ended between two samples is not in it. So every
// sample also reads SHOW STATS, where PgBouncer adds up how long the clients
// of an alias have waited and how many transactions they ran, and the run
// judges the wait per transaction of every pool over the whole run. An
// alias belongs to one user (pg_hba.conf), so the totals of an alias are
// those of its pool.

// poolKey names a pool of PgBouncer: an alias and a user.
type poolKey struct {
	Database string `json:"database"`
	User     string `json:"user"`
}

func (k poolKey) String() string {
	return k.Database + "/" + k.User
}

// poolWait is one pool at one moment.
type poolWait struct {
	poolKey
	// Waiting is cl_waiting: the clients that have sent a query and have no
	// server connection yet.
	Waiting int64
	// MaxWait is how long the oldest of them has waited: maxwait, in whole
	// seconds, and maxwait_us, the microseconds on top.
	MaxWait time.Duration
	// Waited is how long all the clients of the alias have waited since
	// PgBouncer started, total_wait_time of SHOW STATS, and Transactions how
	// many transactions it has run, total_xact_count.
	Waited       time.Duration
	Transactions int64
}

// pgbouncerSample is the pools of PgBouncer at one moment of the run.
type pgbouncerSample struct {
	// At is the time since the load started.
	At    time.Duration
	Pools []poolWait
}

// consoleDatabase is the database of the console of PgBouncer; its pool is
// the console itself, not a pool of server connections.
const consoleDatabase = "pgbouncer"

// readPools reads the pools of PgBouncer once, over a connection of its own
// that it closes before it returns, within hangAfter.
func readPools(ctx context.Context, dsn string) ([]poolWait, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
	defer cancel()

	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return nil, errors.New(statsDSNVariable + " is not a connection string of PostgreSQL")
	}
	// The console answers the simple protocol only: it prepares nothing.
	config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("connect to the console of PgBouncer: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	rows, err := conn.Query(ctx, "SHOW POOLS")
	if err != nil {
		return nil, fmt.Errorf("SHOW POOLS: %w", err)
	}
	// By the names of the columns: a version of PgBouncer adds columns
	// between them.
	found, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		return nil, fmt.Errorf("SHOW POOLS: %w", err)
	}
	rows, err = conn.Query(ctx, "SHOW STATS")
	if err != nil {
		return nil, fmt.Errorf("SHOW STATS: %w", err)
	}
	stats, err := pgx.CollectRows(rows, pgx.RowToMap)
	if err != nil {
		return nil, fmt.Errorf("SHOW STATS: %w", err)
	}
	totals := map[string]aliasTotals{}
	for _, row := range stats {
		alias, err := totalsOf(row)
		if err != nil {
			return nil, fmt.Errorf("SHOW STATS: %w", err)
		}
		totals[alias.database] = alias
	}

	pools := make([]poolWait, 0, len(found))
	for _, row := range found {
		pool, err := poolOf(row)
		if err != nil {
			return nil, fmt.Errorf("SHOW POOLS: %w", err)
		}
		if pool.Database == consoleDatabase {
			continue
		}
		alias, found := totals[pool.Database]
		if !found {
			return nil, fmt.Errorf("SHOW STATS has no alias %s", pool.Database)
		}
		pool.Waited, pool.Transactions = alias.waited, alias.transactions
		pools = append(pools, pool)
	}
	return pools, nil
}

// aliasTotals is one row of SHOW STATS: an alias and what its clients have
// waited and run since PgBouncer started.
type aliasTotals struct {
	database     string
	waited       time.Duration
	transactions int64
}

// totalsOf reads one row of SHOW STATS.
func totalsOf(row map[string]any) (aliasTotals, error) {
	var totals aliasTotals
	var isText bool
	if totals.database, isText = row["database"].(string); !isText {
		return aliasTotals{}, fmt.Errorf("column database is %T, not the type PgBouncer gives it", row["database"])
	}
	var micros int64
	for _, column := range []struct {
		name string
		into *int64
	}{
		{name: "total_wait_time", into: &micros},
		{name: "total_xact_count", into: &totals.transactions},
	} {
		value, found := row[column.name]
		if !found {
			return aliasTotals{}, fmt.Errorf("no column %s", column.name)
		}
		var isNumber bool
		if *column.into, isNumber = integer(value); !isNumber {
			return aliasTotals{}, fmt.Errorf("column %s is %T, not the type PgBouncer gives it", column.name, value)
		}
	}
	totals.waited = time.Duration(micros) * time.Microsecond
	return totals, nil
}

// poolOf reads one row of SHOW POOLS.
func poolOf(row map[string]any) (poolWait, error) {
	var pool poolWait
	var seconds, micros int64
	for _, column := range []struct {
		name string
		text *string
		into *int64
	}{
		{name: "database", text: &pool.Database},
		{name: "user", text: &pool.User},
		{name: "cl_waiting", into: &pool.Waiting},
		{name: "maxwait", into: &seconds},
		{name: "maxwait_us", into: &micros},
	} {
		value, found := row[column.name]
		if !found {
			return poolWait{}, fmt.Errorf("no column %s", column.name)
		}
		var isType bool
		if column.text != nil {
			*column.text, isType = value.(string)
		} else {
			*column.into, isType = integer(value)
		}
		if !isType {
			return poolWait{}, fmt.Errorf("column %s is %T, not the type PgBouncer gives it", column.name, value)
		}
	}
	pool.MaxWait = time.Duration(seconds)*time.Second + time.Duration(micros)*time.Microsecond
	return pool, nil
}

// integer reads a whole number of the console. The driver gives one as the
// Go integer of its type in PostgreSQL; the totals of SHOW STATS are
// numeric.
func integer(value any) (int64, bool) {
	switch number := value.(type) {
	case int16:
		return int64(number), true
	case int32:
		return int64(number), true
	case int64:
		return number, true
	case pgtype.Numeric:
		whole, err := number.Int64Value()
		return whole.Int64, err == nil && whole.Valid
	default:
		return 0, false
	}
}

// expectedPool is the pool a connection string leads to: its database is the
// alias, its user the user of the pool.
func expectedPool(dsn, variable string) (poolKey, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return poolKey{}, errors.New(variable + " is not a connection string of PostgreSQL")
	}
	return poolKey{Database: config.Database, User: config.User}, nil
}

// takePgBouncerSample reads the pools of PgBouncer now. Every pool in want
// has to be there: a client that is not in SHOW POOLS does not go through
// PgBouncer, and its waits would pass the budget unseen.
func takePgBouncerSample(ctx context.Context, dsn string, want []poolKey, loadStarted time.Time) (pgbouncerSample, error) {
	at := time.Since(loadStarted)
	pools, err := readPools(ctx, dsn)
	if err != nil {
		return pgbouncerSample{}, err
	}
	for _, key := range want {
		if !slices.ContainsFunc(pools, func(pool poolWait) bool { return pool.poolKey == key }) {
			return pgbouncerSample{}, fmt.Errorf("SHOW POOLS has no pool %s: its client does not go through PgBouncer", key)
		}
	}
	return pgbouncerSample{At: at, Pools: pools}, nil
}

// poolOutcome is what the samples saw of one pool.
type poolOutcome struct {
	poolKey
	// WaitWorstMs is the longest wait of a client of the pool in a sample.
	WaitWorstMs float64 `json:"wait_worst_ms"`
	// WaitingPeak is the most clients of the pool waiting in a sample.
	WaitingPeak int64 `json:"waiting_peak"`
	// Transactions, WaitTotalMs and WaitPerTransactionMs are from the first
	// sample of the pool to its last: the transactions of the alias, how
	// long its clients waited for a server connection in all, and that per
	// transaction, which the budget pgbouncer_wait_per_xact_ms judges.
	Transactions         int64   `json:"transactions"`
	WaitTotalMs          float64 `json:"wait_total_ms"`
	WaitPerTransactionMs float64 `json:"wait_per_transaction_ms"`
}

// errPgBouncerRestarted is the failure of a run in which PgBouncer started
// again: its totals began from zero, and a wait over the run cannot be told
// any more.
var errPgBouncerRestarted = errors.New("PgBouncer restarted during the run")

// measurePgBouncer turns the samples into the worst of every pool, in the
// order the pools were first seen. The totals of SHOW STATS are taken as
// the differences between one sample and the next: a total that went back
// means PgBouncer started again, and the run fails with that reason instead
// of reading the totals of the new PgBouncer as the waits of the run.
func measurePgBouncer(samples []pgbouncerSample) ([]poolOutcome, error) {
	if len(samples) == 0 {
		return nil, errors.New("no sample of the pools of PgBouncer was taken")
	}
	var pools []poolOutcome
	// last has the totals of every pool in the last sample it was in, and
	// lastAt the time of that sample.
	var last []poolWait
	var lastAt []time.Duration
	var waited []time.Duration
	for _, s := range samples {
		for _, pool := range s.Pools {
			i := slices.IndexFunc(pools, func(seen poolOutcome) bool { return seen.poolKey == pool.poolKey })
			if i < 0 {
				pools = append(pools, poolOutcome{poolKey: pool.poolKey})
				last, lastAt, waited = append(last, pool), append(lastAt, s.At), append(waited, 0)
				i = len(pools) - 1
			}
			if pool.Waited < last[i].Waited || pool.Transactions < last[i].Transactions {
				return nil, fmt.Errorf("%w: the totals of the pool %s went back between the samples at %s and %s",
					errPgBouncerRestarted, pool.poolKey, lastAt[i].Round(time.Second), s.At.Round(time.Second))
			}
			pools[i].WaitWorstMs = max(pools[i].WaitWorstMs, float64(pool.MaxWait)/float64(time.Millisecond))
			pools[i].WaitingPeak = max(pools[i].WaitingPeak, pool.Waiting)
			pools[i].Transactions += pool.Transactions - last[i].Transactions
			waited[i] += pool.Waited - last[i].Waited
			last[i], lastAt[i] = pool, s.At
		}
	}
	for i := range pools {
		pools[i].WaitTotalMs = float64(waited[i]) / float64(time.Millisecond)
		if pools[i].Transactions > 0 {
			pools[i].WaitPerTransactionMs = pools[i].WaitTotalMs / float64(pools[i].Transactions)
		}
	}
	return pools, nil
}

// poolNames lists pools for a line of the report.
func poolNames(pools []poolKey) string {
	names := make([]string, len(pools))
	for i, pool := range pools {
		names[i] = pool.String()
	}
	return strings.Join(names, ", ")
}
