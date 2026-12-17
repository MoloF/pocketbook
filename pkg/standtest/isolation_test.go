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

// A role that has taken every connection it may have does not hold up
// another role. Roles a and b share a PostgreSQL whose max_connections
// leaves no room beyond their CONNECTION LIMITs, and a PgBouncer with the
// stand's global settings. Role a has two aliases, like wallet; b has one.
//
// Role a's limits make every layer the one that stops a somewhere: an alias
// lets in fewer server connections than a asks of it, the user fewer than
// its two aliases together, PostgreSQL fewer than the user plus a few
// direct connections. On the stand a user's aliases fit into the user, as
// TestPgBouncerConfig_limits holds; here they do not, so that the user's
// limit is the one that stops a. A layer taken away then shows: the
// configurations below without a limit of a, with a reserve pool or with an
// alias open to every user must break the isolation the full configuration
// keeps.
const (
	isolationMaxConnections = 12 // 3 for the superuser, and 5 + 4 for the roles
	isolationReserveTimeout = "1"
	// The users' query_wait_timeout, the stand's.
	isolationWaitTimeout = 5 * time.Second

	// Role a's server connections: per alias, for its user and for the role
	// in PostgreSQL.
	aliasServerConns = 2
	userServerConns  = 3
	roleConnLimit    = userServerConns + migrationConns
	// Role a's clients: three on its alias a and two on a_load, all its
	// user lets in.
	userClients = 5

	// isolationDatabases and isolationUsers are the test configuration's
	// sections.
	isolationDatabases = `a = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=4 reserve_pool_size=0 min_pool_size=0
a_load = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=3 reserve_pool_size=0 min_pool_size=0
b = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=2 max_db_connections=2 max_db_client_connections=2 reserve_pool_size=0 min_pool_size=0`
	isolationUsers = `a = pool_mode=transaction max_user_connections=3 max_user_client_connections=5 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30
b = pool_mode=transaction max_user_connections=2 max_user_client_connections=2 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30
pgbouncer_stats = max_user_client_connections=5`
	// isolationHBA binds every alias to its user, as the stand's
	// pg_hba.conf does.
	isolationHBA = `host a,a_load a all scram-sha-256
host b b all scram-sha-256
host pgbouncer pgbouncer_stats all scram-sha-256
`
)

// bLatency is how fast role b's query has to be answered while a holds
// everything it may hold.
const bLatency = 200 * time.Millisecond

func TestPgBouncerConfig_roleIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	s := startIsolationStand(ctx, t)

	stand := readFile(t, pgbouncerFile)
	_, global, found := strings.Cut(stand, "\n[pgbouncer]\n")
	if !found || strings.Contains(global, "\n[") {
		t.Fatalf("%s: the section [pgbouncer] is not the last one, and the test takes it whole", pgbouncerFile)
	}
	// The stand's settings, with the reserve pool used after a second
	// rather than the default five, which the test would wait out.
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
		// want is part of a broken rule; empty when none breaks.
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

// isolationStand is the test's PostgreSQL and its roles' passwords.
type isolationStand struct {
	network   *testcontainers.DockerNetwork
	postgres  string // host:port as the test reaches it
	passwords map[string]string
	admin     string // the superuser's connection string
}

func startIsolationStand(ctx context.Context, t *testing.T) *isolationStand {
	t.Helper()
	// Passwords are secrets, not identifiers: crypto/rand text, as in
	// postgres.go, not a UUID v7 whose first 48 bits are the clock.
	s := &isolationStand{passwords: map[string]string{"a": rand.Text(), "b": rand.Text(), statsUser: rand.Text()}}
	adminPassword := rand.Text()

	var err error
	s.network, err = network.New(ctx)
	if err != nil {
		t.Fatalf("create the network: %v", err)
	}
	t.Cleanup(func() { _ = s.network.Remove(context.Background()) })

	// The stand's command, with fewer connections.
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

	// The passwords are made up for this container, so they reach the
	// statement as the test's text, not a stand script's.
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
// may take, and returns the isolation rules that broke.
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
		// The next configuration starts from a PostgreSQL with no session
		// of the roles left.
		s.waitForNoSessions(ctx, t)
	}()

	r := &isolationRun{ctx: ctx, t: t, stand: s, bouncer: bouncer.address, release: make(chan struct{})}
	// One console connection serves every look of the run.
	r.console, err = pgx.Connect(ctx, r.through(statsUser, consoleDatabase))
	if err != nil {
		t.Fatalf("connect to the console of PgBouncer: %v", err)
	}
	defer r.close()

	r.warmUpB()
	r.fillA()
	r.sixthClientOfA()
	r.directConnectionsOfA()
	r.secondClientOfB()
	r.bOnAliasOfA()
	r.waitingClientsOfA()
	r.limitsOfA()
	return r.broken
}

// isolationRun is one configuration's run: the connections it holds and the
// rules it saw broken.
type isolationRun struct {
	ctx     context.Context
	t       *testing.T
	stand   *isolationStand
	bouncer string // PgBouncer's address
	console *pgx.Conn
	broken  []string

	// release lets role a's clients go.
	release chan struct{}
	clients []*heldTransaction
	direct  []*pgx.Conn
	// holder keeps role b's warmed-up server connection in a transaction.
	holder *pgx.Conn
}

func (r *isolationRun) breaks(format string, args ...any) {
	r.broken = append(r.broken, fmt.Sprintf(format, args...))
}

// through returns the connection string to an alias as a user.
func (r *isolationRun) through(user, alias string) string {
	return connString(r.bouncer, user, r.stand.passwords[user], alias)
}

func (r *isolationRun) pools() map[poolName]poolState {
	r.t.Helper()
	pools, err := showPools(r.ctx, r.console)
	if err != nil {
		r.t.Fatal(err)
	}
	return pools
}

// close lets go of what the run holds, latest first.
func (r *isolationRun) close() {
	if r.holder != nil {
		_ = r.holder.Close(context.Background())
	}
	for _, conn := range r.direct {
		_ = conn.Close(context.Background())
	}
	close(r.release)
	for _, c := range r.clients {
		<-c.done
	}
	_ = r.console.Close(context.Background())
}

// warmUpB has role b work before a takes everything, as a running service
// has: b's pool in PgBouncer gets a server connection. The first login to a
// new pool waits for the pool's first server connection, which costs the
// start and is nothing a does.
func (r *isolationRun) warmUpB() {
	r.t.Helper()
	warm, err := pgx.Connect(r.ctx, r.through("b", "b"))
	if err == nil {
		_, err = warm.Exec(r.ctx, "SELECT 1")
		_ = warm.Close(r.ctx)
	}
	if err != nil {
		r.t.Fatalf("role b before role a takes its connections: %v", err)
	}
}

// fillA opens role a's clients, three on its alias a and two on a_load,
// each in a transaction it keeps open. A client that gets no server
// connection waits for one and is let go after query_wait_timeout.
func (r *isolationRun) fillA() {
	r.t.Helper()
	for _, alias := range []string{"a", "a", "a", "a_load", "a_load"} {
		c := holdTransaction(r.ctx, r.through("a", alias), r.release)
		c.alias = alias
		r.clients = append(r.clients, c)
		// On to the next client once the pool has settled: each of its
		// clients is in a transaction or waits, and no server connection is
		// on its way that a waiting one would get. A client also waits a
		// moment while PgBouncer opens a pool's first server connection.
		err := poll(r.ctx, func() (bool, error) {
			pools, err := showPools(r.ctx, r.console)
			if err != nil {
				return false, err
			}
			pool := pools[poolName{alias, "a"}]
			return pool.waiting == unanswered(r.clients, alias) && pool.loggingIn == 0, nil
		})
		if err != nil {
			r.t.Fatalf("a client of role a on %s: %v", alias, err)
		}
	}
}

// sixthClientOfA tries one more client of role a while all five are in. A
// machine so slow that a waiting client was let go before this point cannot
// tell, and says so rather than report a limit it did not test.
func (r *isolationRun) sixthClientOfA() {
	r.t.Helper()
	pools := r.pools()
	if in := pools[poolName{"a", "a"}].clients + pools[poolName{"a_load", "a"}].clients; in != userClients {
		r.t.Fatalf("role a has %d clients in PgBouncer (%+v), want all %d before the next one: a waiting client was let go before %s",
			in, pools, userClients, isolationWaitTimeout)
	}
	if extra, err := pgx.Connect(r.ctx, r.through("a", "a")); err == nil {
		r.breaks("a sixth client of role a got in, its user allows %d", userClients)
		_ = extra.Close(r.ctx)
	} else if !strings.Contains(err.Error(), "client connections exceeded") {
		r.breaks("a sixth client of role a was refused with %v, want the limit of the clients", err)
	}
}

// directConnectionsOfA has role a take what is left of its CONNECTION LIMIT
// around PgBouncer, and wants the next connection refused.
func (r *isolationRun) directConnectionsOfA() {
	r.t.Helper()
	dsn := connString(r.stand.postgres, "a", r.stand.passwords["a"], templateDatabase)
	for range roleConnLimit + 1 {
		conn, err := pgx.Connect(r.ctx, dsn)
		if err != nil {
			// PostgreSQL refuses with 53300 both for the role's limit and
			// for the superuser's slots; only the first is a's limit.
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "53300" || !strings.Contains(pgErr.Message, "too many connections for role") {
				r.breaks("a direct connection of role a was refused with %v, want too many connections for the role (53300)", err)
			}
			break
		}
		r.direct = append(r.direct, conn)
	}
	if sessions := r.stand.sessions(r.ctx, r.t, "a"); sessions > roleConnLimit {
		r.breaks("PostgreSQL has %d sessions of role a, its CONNECTION LIMIT is %d", sessions, roleConnLimit)
	}
}

// secondClientOfB has role b hold its warmed-up server connection in a
// transaction while a second client of b logs in and runs a query.
// PgBouncer has no idle server connection of b to lend and opens one to
// PostgreSQL while a holds everything it may have there. The second client
// is answered at once, because PostgreSQL, not only PgBouncer, kept room for
// b; it waits only for that server connection's login, which PgBouncer adds
// to the alias's total_wait_time.
func (r *isolationRun) secondClientOfB() {
	r.t.Helper()
	waitedBefore := waitedOn(r.ctx, r.t, r.console, "b")
	holder, err := pgx.Connect(r.ctx, r.through("b", "b"))
	if err == nil {
		r.holder = holder
		_, err = holder.Exec(r.ctx, "BEGIN")
	}
	if err != nil {
		r.breaks("the first client of role b cannot begin a transaction: %v", err)
		return
	}
	r.queryOfB(waitedBefore)
	if servers := r.pools()[poolName{"b", "b"}].servers; servers != 2 {
		r.breaks("role b has %d server connections, want 2: the second client did not get a server connection of its own", servers)
	}
}

// queryOfB logs a second client of role b in, runs its query and wants
// both, and the wait for a server connection, under bLatency.
func (r *isolationRun) queryOfB(waitedBefore time.Duration) {
	r.t.Helper()
	started := time.Now()
	b, err := pgx.Connect(r.ctx, r.through("b", "b"))
	if err != nil {
		r.breaks("the second client of role b cannot connect: %v", err)
		return
	}
	_, err = b.Exec(r.ctx, "SELECT 1")
	took := time.Since(started)
	waited := waitedOn(r.ctx, r.t, r.console, "b") - waitedBefore
	_ = b.Close(r.ctx)
	switch {
	case err != nil:
		r.breaks("the query of the second client of role b failed: %v", err)
	case took >= bLatency:
		r.breaks("the login and the query of the second client of role b took %s, want under %s", took, bLatency)
	default:
		r.t.Logf("the login and the query of the second client of role b took %s, of it %s waiting for the new server connection", took, waited)
	}
	if waited >= bLatency {
		r.breaks("role b waited %s for a server connection, want under %s", waited, bLatency)
	}
}

// bOnAliasOfA wants role b, which has a password and room of its own,
// refused on an alias of a before it logs in, as no pg_hba.conf line names
// it there. A user that got past that would have a pool of its own on the
// alias, within the alias's limits and not its user's; here it waits for a
// server connection of a.
func (r *isolationRun) bOnAliasOfA() {
	if intruder, err := pgx.Connect(r.ctx, r.through("b", "a")); err == nil {
		r.breaks("user b got in on alias a, which belongs to user a")
		_ = intruder.Close(r.ctx)
	} else if !strings.Contains(err.Error(), "no authentication method is found") {
		r.breaks("user b got in on alias a, which belongs to user a, and was then told: %v", err)
	}
}

// waitingClientsOfA wants role a's clients that got no server connection
// let go after query_wait_timeout.
func (r *isolationRun) waitingClientsOfA() {
	r.t.Helper()
	timedOut := 0
	for _, c := range r.clients {
		select {
		case <-c.began:
		case <-time.After(isolationWaitTimeout + 10*time.Second):
			r.t.Fatalf("a client of role a still waits %s after query_wait_timeout", 10*time.Second)
		}
		if c.err == nil {
			continue
		}
		if !strings.Contains(c.err.Error(), "query_wait_timeout") {
			r.breaks("a waiting client of role a failed with %v, want query_wait_timeout", c.err)
		}
		timedOut++
	}
	if want := userClients - userServerConns; timedOut != want {
		r.breaks("%d clients of role a were let go after query_wait_timeout, want the %d its server connections leave", timedOut, want)
	}
}

// limitsOfA wants what role a holds, after the reserve pool would have been
// used, within its alias and user limits, and no alias with a reserve pool.
func (r *isolationRun) limitsOfA() {
	r.t.Helper()
	pools := r.pools()
	total := 0
	for _, alias := range []string{"a", "a_load"} {
		servers := pools[poolName{alias, "a"}].servers
		total += servers
		if servers > aliasServerConns {
			r.breaks("pool %s/a has %d server connections, its alias allows %d", alias, servers, aliasServerConns)
		}
	}
	if total > userServerConns {
		r.breaks("role a has %d server connections in PgBouncer, its user allows %d", total, userServerConns)
	}
	reserves, err := showReserves(r.ctx, r.console)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, alias := range []string{"a", "a_load", "b"} {
		if reserves[alias] != 0 {
			r.breaks("alias %s has a reserve pool of %d", alias, reserves[alias])
		}
	}
}

// sessions counts a role's sessions in PostgreSQL.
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
	// clients counts the pool's clients, waiting or not.
	clients int
	waiting int
	// loggingIn counts the server connections on their way.
	loggingIn int
	// servers counts the pool's server connections, in use or not.
	servers int
}

// showPools reads SHOW POOLS from PgBouncer's console, which speaks only
// the simple protocol.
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

// waitedOn reads how long an alias's clients have waited for a server
// connection in all: SHOW STATS' total_wait_time. SHOW STATS lists the
// aliases that have a pool, and every alias the test asks about has had a
// client by then, so a missing row fails the test rather than read as no
// wait.
func waitedOn(ctx context.Context, t *testing.T, console *pgx.Conn, alias string) time.Duration {
	t.Helper()
	rows, err := consoleRows(ctx, console, "SHOW STATS")
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row["database"] == alias {
			// SHOW STATS' totals are numeric.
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

// showReserves reads each alias's reserve pool from SHOW DATABASES: what
// PgBouncer made of the configuration.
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

// number reads an integer console column, int4 in PgBouncer 1.26. Another
// type would read as zero and hide a connection, so it stops the test.
func number(value any) int {
	n, isInt4 := value.(int32)
	if !isInt4 {
		panic(fmt.Sprintf("a column of the console of PgBouncer is %T, want int32", value))
	}
	return int(n)
}
