package standtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
)

// T-0009 AC-01: a role that has taken every connection it may have does not
// hold up another role. Two roles, a and b, share a PostgreSQL whose
// max_connections leaves no room beyond their CONNECTION LIMITs, and a
// PgBouncer with the global settings of the stand. Role a has two aliases,
// like wallet; b has one.
//
// The limits of a are set so that every layer is the one that stops a
// somewhere: an alias lets in fewer server connections than a asks of it,
// the user fewer than its two aliases together, PostgreSQL fewer than the
// user and a few direct connections. On the stand the aliases of a user fit
// into the user, and a test of this package holds that; here they do not,
// so that the limit of the user is ever the one that stops a. Then a layer
// taken away shows: the configurations below without a limit of a, with a
// reserve pool or with an alias open to every user must break the
// isolation the configuration with them keeps.
const (
	isolationMaxConnections = 12 // 3 for the superuser, and 5 + 4 for the roles
	isolationReserveTimeout = "1"
	// The query_wait_timeout of the users, the one of the stand.
	isolationWaitTimeout = 5 * time.Second

	// Of role a: the server connections of each of its two aliases, of its
	// user and of the role in PostgreSQL.
	aliasServerConns = 2
	userServerConns  = 3
	roleConnLimit    = userServerConns + migrationConns
	// Clients of role a: three on its alias a, two on a_load, which is all
	// its user lets in.
	userClients = 5

	// isolationDatabases and isolationUsers are the sections of the
	// configuration of the test.
	isolationDatabases = `a = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=4 reserve_pool_size=0 min_pool_size=0
a_load = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=3 reserve_pool_size=0 min_pool_size=0
b = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=2 reserve_pool_size=0 min_pool_size=0`
	isolationUsers = `a = pool_mode=transaction max_user_connections=3 max_user_client_connections=5 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30
b = pool_mode=transaction max_user_connections=2 max_user_client_connections=2 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30
pgbouncer_stats = max_user_client_connections=5`
	// isolationHBA binds every alias to its user, as pg_hba.conf of the
	// stand does.
	isolationHBA = `host a,a_load a all scram-sha-256
host b b all scram-sha-256
host pgbouncer pgbouncer_stats all scram-sha-256
`
)

// bLatency is how fast a query of role b has to be answered while a holds
// everything it may hold.
const bLatency = 200 * time.Millisecond

func TestRoleThatTookAllItsConnectionsDoesNotHoldUpAnother(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s := startIsolationStand(ctx, t)

	stand := readFile(t, pgbouncerFile)
	_, global, found := strings.Cut(stand, "\n[pgbouncer]\n")
	if !found || strings.Contains(global, "\n[") {
		t.Fatalf("%s: the section [pgbouncer] is not the last one, and the test takes it whole", pgbouncerFile)
	}
	// The settings of the stand; the reserve pool would be used after a
	// second, so that the test does not wait the five of the default.
	base := "[databases]\n" + isolationDatabases + "\n\n[users]\n" + isolationUsers + "\n\n[pgbouncer]\n" + global +
		"\nreserve_pool_timeout = " + isolationReserveTimeout + "\n"

	const (
		userA  = "a = pool_mode=transaction max_user_connections=3 max_user_client_connections=5 "
		aliasA = "a = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=4 reserve_pool_size=0 "
	)
	unchanged := func(c string) string { return c }
	variants := []struct {
		name string
		// config and hba change the configuration and pg_hba.conf.
		config, hba func(string) string
		// want is a part of a broken rule; empty: none is broken.
		want string
	}{
		{name: "the limits written out", config: unchanged, hba: unchanged},
		{
			name:   "user a without its limits",
			config: func(c string) string { return strings.Replace(c, userA, "a = pool_mode=transaction ", 1) },
			hba:    unchanged,
			want:   "its user allows 3",
		},
		{
			name: "alias a without its limits",
			config: func(c string) string {
				return strings.Replace(c, aliasA, "a = host=postgres port=5432 dbname=pocketbook pool_mode=transaction reserve_pool_size=0 ", 1)
			},
			hba:  unchanged,
			want: "pool a/a has 3 server connections",
		},
		{
			name: "a reserve pool for alias a",
			config: func(c string) string {
				return strings.Replace(c, aliasA, strings.Replace(aliasA, "reserve_pool_size=0", "reserve_pool_size=1", 1), 1)
			},
			hba:  unchanged,
			want: "alias a has a reserve pool of 1",
		},
		{
			name:   "alias a open to every user",
			config: unchanged,
			hba:    func(h string) string { return strings.Replace(h, "host a,a_load a ", "host a,a_load all ", 1) },
			want:   "user b got in on alias a",
		},
	}
	for _, variant := range variants {
		t.Run(variant.name, func(t *testing.T) {
			config, hba := variant.config(base), variant.hba(isolationHBA)
			if variant.want != "" && config == base && hba == isolationHBA {
				t.Fatal("the change finds nothing to change in the configuration")
			}
			broken := s.run(ctx, t, config, hba)
			switch {
			case variant.want == "" && len(broken) > 0:
				t.Errorf("role a held up role b, or took more than its limits:\n%s", strings.Join(broken, "\n"))
			case variant.want != "" && !slices.ContainsFunc(broken, func(b string) bool { return strings.Contains(b, variant.want) }):
				t.Errorf("without the limit the test does not see %q; it saw:\n%s", variant.want, strings.Join(broken, "\n"))
			case variant.want != "":
				t.Logf("broken, as it must be:\n%s", strings.Join(broken, "\n"))
			}
		})
	}
}

// isolationStand is the PostgreSQL of the test and the passwords of its
// roles.
type isolationStand struct {
	network   *testcontainers.DockerNetwork
	postgres  string // host:port as seen from the test
	passwords map[string]string
	admin     string // connection string of the superuser
}

func startIsolationStand(ctx context.Context, t *testing.T) *isolationStand {
	t.Helper()
	// Passwords are secrets and not identifiers: random text from crypto/rand,
	// as in postgres.go, not a UUID v7 whose first 48 bits are the clock.
	s := &isolationStand{passwords: map[string]string{"a": rand.Text(), "b": rand.Text(), statsUser: rand.Text()}}
	adminPassword := rand.Text()

	var err error
	s.network, err = network.New(ctx)
	if err != nil {
		t.Fatalf("create the network: %v", err)
	}
	t.Cleanup(func() { _ = s.network.Remove(context.Background()) })

	// The command of the stand, with fewer connections.
	command := slices.Clone(postgresCommand)
	i := slices.Index(command, "max_connections=100")
	if i < 0 {
		t.Fatalf("the command of the stand %q sets no max_connections=100 to change", postgresCommand)
	}
	command[i] = fmt.Sprintf("max_connections=%d", isolationMaxConnections)

	container, err := postgres.Run(ctx, PostgresImage,
		testcontainers.WithCmd(command...),
		postgres.WithUsername(adminUser),
		postgres.WithPassword(adminPassword),
		postgres.WithDatabase(templateDatabase),
		network.WithNetwork([]string{postgresHost}, s.network),
		postgres.BasicWaitStrategies(),
	)
	t.Cleanup(func() { _ = testcontainers.TerminateContainer(container) })
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatal(err)
	}
	s.postgres = net.JoinHostPort(host, port.Port())
	s.admin = connString(s.postgres, adminUser, adminPassword, templateDatabase)

	// The passwords are made up for this container: they reach the
	// statement as text of the test, not of a script of the stand.
	for _, role := range []struct {
		name  string
		limit int
	}{{"a", roleConnLimit}, {"b", 2 + migrationConns}} {
		statement := fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' CONNECTION LIMIT %d", role.name, s.passwords[role.name], role.limit)
		if err := exec(ctx, s.admin, statement); err != nil {
			t.Fatalf("create the role %s: %v", role.name, err)
		}
	}
	return s
}

func exec(ctx context.Context, dsn, statement string, args ...any) error {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, statement, args...)
	return errors.Join(err, conn.Close(ctx))
}

// run starts a PgBouncer with config and hba, lets role a take everything it
// may take, and returns the rules of the isolation that broke.
func (s *isolationStand) run(ctx context.Context, t *testing.T, config, hba string) []string {
	t.Helper()
	var authFile strings.Builder
	for _, user := range []string{"a", "b", statsUser} {
		fmt.Fprintf(&authFile, "%q %q\n", user, s.passwords[user])
	}
	bouncer, err := startPgBouncerWithUsers(ctx, s.network, config, hba, authFile.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := bouncer.terminate(); err != nil {
			t.Error(err)
		}
		// The next configuration starts from a PostgreSQL that has no
		// session of the roles left.
		s.waitForNoSessions(ctx, t)
	}()

	var broken []string
	breaks := func(format string, args ...any) { broken = append(broken, fmt.Sprintf(format, args...)) }
	through := func(user, alias string) string {
		return connString(bouncer.address, user, s.passwords[user], alias)
	}
	// One connection to the console serves every look of the run.
	console, err := pgx.Connect(ctx, through(statsUser, "pgbouncer"))
	if err != nil {
		t.Fatalf("connect to the console of PgBouncer: %v", err)
	}
	defer func() { _ = console.Close(context.Background()) }()

	// Role b has worked before a takes everything, as a service that runs
	// has: its pool in PgBouncer has a server connection. The first login
	// to a new pool waits for the first server connection of the pool,
	// which is the cost of starting it and nothing a does.
	warm, err := pgx.Connect(ctx, through("b", "b"))
	if err == nil {
		_, err = warm.Exec(ctx, "SELECT 1")
		_ = warm.Close(ctx)
	}
	if err != nil {
		t.Fatalf("role b before role a takes its connections: %v", err)
	}

	// Role a: three clients on its alias a and two on a_load, each in a
	// transaction it keeps open. A client that gets no server connection
	// waits for one, and is let go after query_wait_timeout.
	release := make(chan struct{})
	var clients []*heldTransaction
	defer func() {
		close(release)
		for _, c := range clients {
			<-c.done
		}
	}()
	for _, alias := range []string{"a", "a", "a", "a_load", "a_load"} {
		c := holdTransaction(ctx, through("a", alias), release)
		c.alias = alias
		clients = append(clients, c)
		// On to the next client once the pool has settled: every client of
		// it is in a transaction or waits, and no server connection is on
		// its way that a waiting one would get. A client waits for a moment
		// too while PgBouncer opens the first server connection of a pool.
		err := poll(ctx, func() (bool, error) {
			pools, err := showPools(ctx, console)
			if err != nil {
				return false, err
			}
			pool := pools[poolName{alias, "a"}]
			return pool.waiting == unanswered(clients, alias) && pool.loggingIn == 0, nil
		})
		if err != nil {
			t.Fatalf("a client of role a on %s: %v", alias, err)
		}
	}

	// One more client of role a, while all five are in. A machine so slow
	// that a waiting client was let go before this point cannot tell, and
	// says so rather than report a limit it did not test.
	pools, err := showPools(ctx, console)
	if err != nil {
		t.Fatal(err)
	}
	if in := pools[poolName{"a", "a"}].clients + pools[poolName{"a_load", "a"}].clients; in != userClients {
		t.Fatalf("role a has %d clients in PgBouncer (%+v), want all %d before the next one: a waiting client was let go before %s",
			in, pools, userClients, isolationWaitTimeout)
	}
	if extra, err := pgx.Connect(ctx, through("a", "a")); err == nil {
		breaks("a sixth client of role a got in, its user allows %d", userClients)
		_ = extra.Close(ctx)
	} else if !strings.Contains(err.Error(), "client connections exceeded") {
		breaks("a sixth client of role a was refused with %v, want the limit of the clients", err)
	}

	// Role a takes what is left of its CONNECTION LIMIT around PgBouncer,
	// and is refused the next connection.
	var direct []*pgx.Conn
	defer func() {
		for _, conn := range direct {
			_ = conn.Close(context.Background())
		}
	}()
	for range roleConnLimit + 1 {
		conn, err := pgx.Connect(ctx, connString(s.postgres, "a", s.passwords["a"], templateDatabase))
		if err != nil {
			// PostgreSQL refuses with 53300 for the limit of the role and
			// for the slots of the superuser alike; only the first is the
			// limit of a.
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "53300" || !strings.Contains(pgErr.Message, "too many connections for role") {
				breaks("a direct connection of role a was refused with %v, want too many connections for the role (53300)", err)
			}
			break
		}
		direct = append(direct, conn)
	}
	if sessions := s.sessions(ctx, t, "a"); sessions > roleConnLimit {
		breaks("PostgreSQL has %d sessions of role a, its CONNECTION LIMIT is %d", sessions, roleConnLimit)
	}

	// Role b holds the server connection it warmed up in a transaction, and
	// a second client of b logs in and runs a query: PgBouncer has no idle
	// server connection of b to lend it and opens a new one to PostgreSQL,
	// while a holds every connection it may have there. The second client
	// is answered at once: PostgreSQL has kept room for b, not only
	// PgBouncer. It waits only for the login of that server connection,
	// which PgBouncer adds to total_wait_time of the alias.
	waitedBefore := waitedOn(ctx, t, console, "b")
	holder, err := pgx.Connect(ctx, through("b", "b"))
	if err == nil {
		_, err = holder.Exec(ctx, "BEGIN")
	}
	if err != nil {
		breaks("the first client of role b cannot begin a transaction: %v", err)
	} else {
		defer func() { _ = holder.Close(context.Background()) }()
		started := time.Now()
		b, err := pgx.Connect(ctx, through("b", "b"))
		if err != nil {
			breaks("the second client of role b cannot connect: %v", err)
		} else {
			_, err := b.Exec(ctx, "SELECT 1")
			took := time.Since(started)
			waited := waitedOn(ctx, t, console, "b") - waitedBefore
			_ = b.Close(ctx)
			switch {
			case err != nil:
				breaks("the query of the second client of role b failed: %v", err)
			case took >= bLatency:
				breaks("the login and the query of the second client of role b took %s, want under %s", took, bLatency)
			default:
				t.Logf("the login and the query of the second client of role b took %s, of it %s waiting for the new server connection", took, waited)
			}
			if waited >= bLatency {
				breaks("role b waited %s for a server connection, want under %s", waited, bLatency)
			}
		}
		pools, err := showPools(ctx, console)
		if err != nil {
			t.Fatal(err)
		}
		if servers := pools[poolName{"b", "b"}].servers; servers != 2 {
			breaks("role b has %d server connections, want 2: the second client did not get a server connection of its own", servers)
		}
	}

	// An alias belongs to its user: role b, which has a password and room
	// of its own, is refused on an alias of a before it logs in, as no
	// line of pg_hba.conf names it there. A user that got past that would
	// have a pool of its own on the alias, within the limits of the alias
	// and not of its user; here it waits for a server connection of a.
	if intruder, err := pgx.Connect(ctx, through("b", "a")); err == nil {
		breaks("user b got in on alias a, which belongs to user a")
		_ = intruder.Close(ctx)
	} else if !strings.Contains(err.Error(), "no authentication method is found") {
		breaks("user b got in on alias a, which belongs to user a, and was then told: %v", err)
	}

	// The clients that got no server connection are let go, and the ones
	// that have one still hold it, longer than the reserve pool waits.
	timedOut := 0
	for _, c := range clients {
		select {
		case <-c.began:
		case <-time.After(isolationWaitTimeout + 10*time.Second):
			t.Fatalf("a client of role a still waits %s after query_wait_timeout", 10*time.Second)
		}
		if c.err != nil {
			if !strings.Contains(c.err.Error(), "query_wait_timeout") {
				breaks("a waiting client of role a failed with %v, want query_wait_timeout", c.err)
			}
			timedOut++
		}
	}
	if want := userClients - userServerConns; timedOut != want {
		breaks("%d clients of role a were let go after query_wait_timeout, want the %d its server connections leave", timedOut, want)
	}

	// What role a holds now, after the reserve pool would have been used.
	pools, err = showPools(ctx, console)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, alias := range []string{"a", "a_load"} {
		servers := pools[poolName{alias, "a"}].servers
		total += servers
		if servers > aliasServerConns {
			breaks("pool %s/a has %d server connections, its alias allows %d", alias, servers, aliasServerConns)
		}
	}
	if total > userServerConns {
		breaks("role a has %d server connections in PgBouncer, its user allows %d", total, userServerConns)
	}
	reserves, err := showReserves(ctx, console)
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range []string{"a", "a_load", "b"} {
		if reserves[alias] != 0 {
			breaks("alias %s has a reserve pool of %d", alias, reserves[alias])
		}
	}
	return broken
}

// sessions counts the sessions of a role in PostgreSQL.
func (s *isolationStand) sessions(ctx context.Context, t *testing.T, role string) int {
	t.Helper()
	conn, err := pgx.Connect(ctx, s.admin)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var count int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE usename = $1`, role).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func (s *isolationStand) waitForNoSessions(ctx context.Context, t *testing.T) {
	t.Helper()
	err := poll(ctx, func() (bool, error) {
		return s.sessions(ctx, t, "a")+s.sessions(ctx, t, "b") == 0, nil
	})
	if err != nil {
		t.Fatalf("sessions of the roles are left: %v", err)
	}
}

// heldTransaction is a client that begins a transaction and keeps it open.
type heldTransaction struct {
	alias string
	// began is closed once BEGIN has an answer, err: nil when the client
	// has a server connection.
	began chan struct{}
	err   error
	// done is closed once the client is gone.
	done chan struct{}
}

func holdTransaction(ctx context.Context, dsn string, release <-chan struct{}) *heldTransaction {
	h := &heldTransaction{began: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(h.done)
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			defer func() { _ = conn.Close(context.Background()) }()
			_, err = conn.Exec(ctx, "BEGIN")
		}
		h.err = err
		close(h.began)
		if err != nil {
			return
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}()
	return h
}

// unanswered counts the clients on an alias whose BEGIN has no answer yet.
func unanswered(clients []*heldTransaction, alias string) int {
	count := 0
	for _, c := range clients {
		select {
		case <-c.began:
		default:
			if c.alias == alias {
				count++
			}
		}
	}
	return count
}

// poll asks until the answer is true, ctx ends or ten seconds have passed.
func poll(ctx context.Context, done func() (bool, error)) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok, err := done()
		if err != nil || ok {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("not within 10s")
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type poolName struct{ database, user string }

type poolState struct {
	// clients are the clients of the pool, waiting or not.
	clients int
	waiting int
	// loggingIn are the server connections on their way.
	loggingIn int
	// servers are the server connections of the pool, in use or not.
	servers int
}

// showPools reads SHOW POOLS from the console of PgBouncer, which answers
// the simple protocol only.
func showPools(ctx context.Context, console *pgx.Conn) (map[poolName]poolState, error) {
	rows, err := consoleRows(ctx, console, "SHOW POOLS")
	if err != nil {
		return nil, err
	}
	pools := map[poolName]poolState{}
	for _, row := range rows {
		name := poolName{row["database"].(string), row["user"].(string)}
		pools[name] = poolState{
			clients:   number(row["cl_active"]) + number(row["cl_waiting"]),
			waiting:   number(row["cl_waiting"]),
			loggingIn: number(row["sv_login"]),
			servers:   number(row["sv_active"]) + number(row["sv_idle"]) + number(row["sv_used"]) + number(row["sv_tested"]) + number(row["sv_login"]),
		}
	}
	return pools, nil
}

// waitedOn reads how long the clients of an alias have waited for a server
// connection in all, total_wait_time of SHOW STATS. SHOW STATS lists the
// aliases that have a pool, and every alias the test asks about has had a
// client by then: a missing row fails the test, it is not read as no wait.
func waitedOn(ctx context.Context, t *testing.T, console *pgx.Conn, alias string) time.Duration {
	t.Helper()
	rows, err := consoleRows(ctx, console, "SHOW STATS")
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row["database"] == alias {
			// The totals of SHOW STATS are numeric.
			total, isNumeric := row["total_wait_time"].(pgtype.Numeric)
			if !isNumeric {
				t.Fatalf("total_wait_time of SHOW STATS is %T, want numeric", row["total_wait_time"])
			}
			micros, err := total.Int64Value()
			if err != nil || !micros.Valid {
				t.Fatalf("total_wait_time of SHOW STATS: %v", err)
			}
			return time.Duration(micros.Int64) * time.Microsecond
		}
	}
	t.Fatalf("SHOW STATS has no row of the alias %s", alias)
	return 0
}

// showReserves reads the reserve pool of every alias from SHOW DATABASES:
// what PgBouncer has made of the configuration.
func showReserves(ctx context.Context, console *pgx.Conn) (map[string]int, error) {
	rows, err := consoleRows(ctx, console, "SHOW DATABASES")
	if err != nil {
		return nil, err
	}
	reserves := map[string]int{}
	for _, row := range rows {
		reserves[row["name"].(string)] = number(row["reserve_pool_size"])
	}
	return reserves, nil
}

func consoleRows(ctx context.Context, console *pgx.Conn, command string) ([]map[string]any, error) {
	rows, err := console.Query(ctx, command, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToMap)
}

// number reads an integer column of the console: int4 in PgBouncer 1.26.
// Another type would read as zero and hide a connection, so it stops the
// test.
func number(value any) int {
	n, isInt4 := value.(int32)
	if !isInt4 {
		panic(fmt.Sprintf("a column of the console of PgBouncer is %T, want int32", value))
	}
	return int(n)
}
