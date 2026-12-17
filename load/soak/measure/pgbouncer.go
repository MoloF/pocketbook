package measure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

// StatsDSNVariable is the connection string of PgBouncer's statistics
// console.
const StatsDSNVariable = "PGBOUNCER_STATS_DSN"

// consoleDatabase is the database of the console of PgBouncer; its pool is
// the console itself, not a pool of server connections.
const consoleDatabase = "pgbouncer"

// PoolKey names a PgBouncer pool: an alias and a user. The service and every
// harness load reach the database through an alias and server connections of
// their own, and each is judged apart.
type PoolKey struct {
	Database string `json:"database"`
	User     string `json:"user"`
}

func (k PoolKey) String() string {
	return k.Database + "/" + k.User
}

// PoolWait is one pool at one moment.
type PoolWait struct {
	PoolKey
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

// PgBouncerSample is the pools of PgBouncer at one moment of the run.
type PgBouncerSample struct {
	// At is the time since the load started.
	At    time.Duration
	Pools []PoolWait
}

// MarshalJSON writes the sample as the report holds it: the waits in
// milliseconds.
func (s PgBouncerSample) MarshalJSON() ([]byte, error) {
	type pool struct {
		PoolKey
		Waiting       int64   `json:"cl_waiting"`
		MaxWaitMillis float64 `json:"maxwait_ms"`
		// The totals of the alias since PgBouncer started.
		WaitedMillis float64 `json:"total_wait_ms"`
		Transactions int64   `json:"total_xact_count"`
	}
	pools := make([]pool, len(s.Pools))
	for i, p := range s.Pools {
		pools[i] = pool{
			PoolKey: p.PoolKey, Waiting: p.Waiting,
			MaxWaitMillis: Round(float64(p.MaxWait) / float64(time.Millisecond)),
			WaitedMillis:  Round(float64(p.Waited) / float64(time.Millisecond)),
			Transactions:  p.Transactions,
		}
	}
	return json.Marshal(struct {
		AtSeconds float64 `json:"at_seconds"`
		Pools     []pool  `json:"pools"`
	}{AtSeconds: Round(s.At.Seconds()), Pools: pools})
}

// TakePgBouncerSample reads the pools of PgBouncer now. Every pool in want
// has to be there: a client that is not in SHOW POOLS does not go through
// PgBouncer, and its waits would pass the budget unseen.
func TakePgBouncerSample(ctx context.Context, dsn string, want []PoolKey, loadStarted time.Time) (PgBouncerSample, error) {
	at := time.Since(loadStarted)
	pools, err := readPools(ctx, dsn)
	if err != nil {
		return PgBouncerSample{}, err
	}
	for _, key := range want {
		if !slices.ContainsFunc(pools, func(pool PoolWait) bool { return pool.PoolKey == key }) {
			return PgBouncerSample{}, fmt.Errorf("SHOW POOLS has no pool %s: its client does not go through PgBouncer", key)
		}
	}
	return PgBouncerSample{At: at, Pools: pools}, nil
}

// readPools reads the pools of PgBouncer once, over a connection of its own
// that it closes before it returns, within harness.HangAfter.
//
// SHOW POOLS tells only of the clients waiting at the moment of a sample; a
// wait that began and ended between two samples is not in it. So SHOW STATS
// is read with it, where PgBouncer adds up how long the clients of an alias
// have waited and how many transactions they ran. An alias belongs to one
// user (pg_hba.conf), so the totals of an alias are those of its pool.
func readPools(ctx context.Context, dsn string) ([]PoolWait, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()

	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return nil, errors.New(StatsDSNVariable + " is not a connection string of PostgreSQL")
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
	totals, err := readTotals(ctx, conn)
	if err != nil {
		return nil, err
	}

	pools := make([]PoolWait, 0, len(found))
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

// readTotals reads SHOW STATS, the totals of every alias by its name.
func readTotals(ctx context.Context, conn *pgx.Conn) (map[string]aliasTotals, error) {
	rows, err := conn.Query(ctx, "SHOW STATS")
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
	return totals, nil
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
func poolOf(row map[string]any) (PoolWait, error) {
	var pool PoolWait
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
			return PoolWait{}, fmt.Errorf("no column %s", column.name)
		}
		var isType bool
		if column.text != nil {
			*column.text, isType = value.(string)
		} else {
			*column.into, isType = integer(value)
		}
		if !isType {
			return PoolWait{}, fmt.Errorf("column %s is %T, not the type PgBouncer gives it", column.name, value)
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

// ExpectedPool is the pool a connection string leads to: its database is the
// alias, its user the user of the pool.
func ExpectedPool(dsn, variable string) (PoolKey, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		// The error of the driver would quote the connection string.
		return PoolKey{}, errors.New(variable + " is not a connection string of PostgreSQL")
	}
	return PoolKey{Database: config.Database, User: config.User}, nil
}
