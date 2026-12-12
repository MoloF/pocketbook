package standtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The limits of the connections are written out for every role on every
// layer: CONNECTION LIMIT in postgres/init.sh, a user and its aliases in
// pgbouncer/pgbouncer.ini, which alias belongs to which user in
// pgbouncer/pg_hba.conf, max_connections in compose.yaml. checkLimits reads
// the four files and names every rule they break. The stand of `make up` is
// built from the same files, and the job stand of CI checks the running
// stand once more.

// The files of the stand, from the directory of this package.
const (
	initScriptFile   = "../../" + initScript
	pgbouncerFile    = "../../" + pgbouncerConfig
	pgbouncerHBAFile = "../../" + pgbouncerHBA
)

// migrationConns is what CONNECTION LIMIT of a role keeps above the server
// connections PgBouncer may open for it: `make migrate` connects directly.
const migrationConns = 2

// spareConns is what the limits of all the roles leave free of the
// connections PostgreSQL gives roles that are not superusers.
const spareConns = 10

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// pgbouncerINI is pgbouncer.ini read into its sections. An alias and a user
// are lines of the form `name = key=value key=value`.
type pgbouncerINI struct {
	settings  map[string]string
	databases map[string]map[string]string
	users     map[string]map[string]string
}

func parsePgBouncerINI(text string) (pgbouncerINI, error) {
	ini := pgbouncerINI{
		settings:  map[string]string{},
		databases: map[string]map[string]string{},
		users:     map[string]map[string]string{},
	}
	section := ""
	for number, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, ";") || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.Trim(line, "[]")
			continue
		}
		name, value, found := strings.Cut(line, "=")
		if !found {
			return pgbouncerINI{}, fmt.Errorf("line %d: no `=` in %q", number+1, line)
		}
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		switch section {
		case "pgbouncer":
			ini.settings[name] = value
		case "databases", "users":
			pairs := map[string]string{}
			for _, pair := range strings.Fields(value) {
				key, v, found := strings.Cut(pair, "=")
				if !found {
					return pgbouncerINI{}, fmt.Errorf("line %d: no `=` in %q", number+1, pair)
				}
				pairs[key] = v
			}
			if section == "databases" {
				ini.databases[name] = pairs
			} else {
				ini.users[name] = pairs
			}
		default:
			return pgbouncerINI{}, fmt.Errorf("line %d: %q is in no known section", number+1, line)
		}
	}
	return ini, nil
}

// The roles of init.sh that log in, with their CONNECTION LIMIT.
var (
	createRole      = regexp.MustCompile(`(?m)^CREATE ROLE (\w+)([^;]*);`)
	connectionLimit = regexp.MustCompile(`CONNECTION LIMIT (-?\d+)`)
)

// parseHBA reads pg_hba.conf into the users every database of it is open
// to. A line has to name its databases and users: a word that stands for
// more than itself is a problem, and so is any type but host and any
// method but scram-sha-256.
func parseHBA(text string) (owners map[string][]string, problems []error) {
	owners = map[string][]string{}
	for number, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 5 || fields[0] != "host" || fields[4] != "scram-sha-256" {
			problems = append(problems, fmt.Errorf("pg_hba.conf, line %d: %q, want host, databases, users, address and scram-sha-256", number+1, line))
			continue
		}
		databases, users := strings.Split(fields[1], ","), strings.Split(fields[2], ",")
		for _, name := range slices.Concat(databases, users) {
			if slices.Contains([]string{"all", "sameuser", "samerole", "samegroup", "replication"}, name) || strings.HasPrefix(name, "@") || strings.HasPrefix(name, "+") {
				problems = append(problems, fmt.Errorf("pg_hba.conf, line %d names %s: an alias is open to the users written down and no others", number+1, name))
			}
		}
		for _, database := range databases {
			for _, user := range users {
				if !slices.Contains(owners[database], user) {
					owners[database] = append(owners[database], user)
				}
			}
		}
	}
	return owners, problems
}

// postgresSetting reads a `-c name=value` of the command of the service
// postgres in compose.yaml.
func postgresSetting(command []string, name string) (int, error) {
	for i, word := range command {
		if value, found := strings.CutPrefix(word, name+"="); found && i > 0 && command[i-1] == "-c" {
			return strconv.Atoi(value)
		}
	}
	return 0, fmt.Errorf("the command of postgres in compose.yaml does not set %s", name)
}

// composeCommand reads the `command:` of a service of compose.yaml.
func composeCommand(compose, service string) ([]string, error) {
	_, rest, found := strings.Cut(compose, "\n  "+service+":\n")
	if !found {
		return nil, fmt.Errorf("compose.yaml has no service %s", service)
	}
	for line := range strings.SplitSeq(rest, "\n") {
		// The keys of the service are four spaces in. A line that is two
		// spaces in belongs to what follows the service.
		if len(line) > 2 && strings.HasPrefix(line, "  ") && line[2] != ' ' {
			break
		}
		if command, isCommand := strings.CutPrefix(line, "    command: "); isCommand {
			var words []string
			// The file writes the command as a list in brackets, which is JSON.
			if err := json.Unmarshal([]byte(command), &words); err != nil {
				return nil, fmt.Errorf("command of %s: %w", service, err)
			}
			return words, nil
		}
	}
	return nil, fmt.Errorf("the service %s of compose.yaml has no command", service)
}

// positive reads a setting that must be a number above zero.
func positive(settings map[string]string, name string) (int, error) {
	value, found := settings[name]
	if !found {
		return 0, fmt.Errorf("%s is not set", name)
	}
	number, err := strconv.Atoi(value)
	if err != nil || number <= 0 {
		return 0, fmt.Errorf("%s is %q, want a number above zero: zero means no limit", name, value)
	}
	return number, nil
}

// checkLimits returns every rule of the limits the four files break, or
// nil.
func checkLimits(compose, initScript, ini, hba string) error {
	var problems []error
	problem := func(format string, args ...any) {
		problems = append(problems, fmt.Errorf(format, args...))
	}

	if !strings.Contains(compose, "\n  pgbouncer:\n    image: "+PgBouncerImage+"\n") {
		problem("the service pgbouncer of compose.yaml is not on the image of the tests, %s", PgBouncerImage)
	}

	// Every role that logs in has a limit of its own in PostgreSQL.
	limits := map[string]int{}
	for _, role := range createRole.FindAllStringSubmatch(initScript, -1) {
		name, options := role[1], role[2]
		if !regexp.MustCompile(`\bLOGIN\b`).MatchString(options) {
			continue
		}
		found := connectionLimit.FindStringSubmatch(options)
		if found == nil {
			problem("role %s logs in and has no CONNECTION LIMIT", name)
			continue
		}
		limit, _ := strconv.Atoi(found[1])
		if limit <= 0 {
			problem("role %s logs in with CONNECTION LIMIT %d, want a number above zero", name, limit)
			continue
		}
		limits[name] = limit
	}
	if len(limits) == 0 && len(problems) == 0 {
		problem("init.sh creates no role that logs in")
	}

	// They fit into PostgreSQL, with room to spare.
	command, err := composeCommand(compose, "postgres")
	if err != nil {
		problem("%v", err)
	} else {
		maxConnections, errMax := postgresSetting(command, "max_connections")
		reserved, errReserved := postgresSetting(command, "superuser_reserved_connections")
		if err := errors.Join(errMax, errReserved); err != nil {
			problem("%v", err)
		} else {
			sum := 0
			for _, limit := range limits {
				sum += limit
			}
			if room := maxConnections - reserved - spareConns; sum > room {
				problem("the roles may hold %d connections and PostgreSQL has %d for them: max_connections %d less superuser_reserved_connections %d less %d to spare",
					sum, room, maxConnections, reserved, spareConns)
			}
		}
	}

	bouncer, err := parsePgBouncerINI(ini)
	if err != nil {
		problem("pgbouncer.ini: %v", err)
		return errors.Join(problems...)
	}

	// Transaction mode and no reserve, everywhere.
	if mode := bouncer.settings["pool_mode"]; mode != "transaction" {
		problem("pool_mode of [pgbouncer] is %q, want transaction", mode)
	}
	if reserve := bouncer.settings["reserve_pool_size"]; reserve != "0" {
		problem("reserve_pool_size of [pgbouncer] is %q, want 0 written out", reserve)
	}
	for _, name := range []string{"default_pool_size", "query_wait_timeout"} {
		if _, err := positive(bouncer.settings, name); err != nil {
			problem("[pgbouncer]: %v", err)
		}
	}
	maxClientConn, err := positive(bouncer.settings, "max_client_conn")
	if err != nil {
		problem("[pgbouncer]: %v", err)
	}
	if auth := bouncer.settings["auth_type"]; auth != "hba" || bouncer.settings["auth_hba_file"] == "" {
		problem("auth_type of [pgbouncer] is %q, want hba with auth_hba_file: pg_hba.conf binds an alias to its user", auth)
	}

	for _, alias := range slices.Sorted(maps.Keys(bouncer.databases)) {
		settings := bouncer.databases[alias]
		if alias == "*" {
			problem("the stand has the alias *: a database without an alias of its own would get a pool")
		}
		if mode := settings["pool_mode"]; mode != "transaction" {
			problem("alias %s: pool_mode is %q, want transaction written out", alias, mode)
		}
		if reserve := settings["reserve_pool_size"]; reserve != "0" {
			problem("alias %s: reserve_pool_size is %q, want 0 written out", alias, reserve)
		}
		for _, name := range []string{"pool_size", "max_db_connections", "max_db_client_connections"} {
			if _, err := positive(settings, name); err != nil {
				problem("alias %s: %v", alias, err)
			}
		}
	}

	// Every role that logs in is a user of PgBouncer with limits of its
	// own, and the server connections PgBouncer may open for it leave room
	// for the migrations within its CONNECTION LIMIT. userServers and
	// userClients keep the limits of every user that has them.
	statsUsers := strings.Split(bouncer.settings["stats_users"], ",")
	userServers, userClients := map[string]int{}, map[string]int{}
	for _, user := range slices.Sorted(maps.Keys(bouncer.users)) {
		settings := bouncer.users[user]
		if clients, err := positive(settings, "max_user_client_connections"); err == nil {
			userClients[user] = clients
		}
		if slices.Contains(statsUsers, user) {
			if _, err := positive(settings, "max_user_client_connections"); err != nil {
				problem("user %s: %v", user, err)
			}
			continue
		}
		limit, isRole := limits[user]
		if !isRole {
			problem("user %s is neither a role of init.sh that logs in nor the account of the console", user)
			continue
		}
		if mode := settings["pool_mode"]; mode != "transaction" {
			problem("user %s: pool_mode is %q, want transaction written out", user, mode)
		}
		if reserve := settings["reserve_pool_size"]; reserve != "0" {
			problem("user %s: reserve_pool_size is %q, want 0 written out", user, reserve)
		}
		if _, set := settings["pool_size"]; set {
			problem("user %s sets pool_size: PgBouncer would give every pool of the user that size, whatever its alias says", user)
		}
		for _, name := range []string{"max_user_client_connections", "query_wait_timeout", "idle_transaction_timeout"} {
			if _, err := positive(settings, name); err != nil {
				problem("user %s: %v", user, err)
			}
		}
		servers, err := positive(settings, "max_user_connections")
		if err != nil {
			problem("user %s: %v", user, err)
			continue
		}
		userServers[user] = servers
		if servers+migrationConns > limit {
			problem("user %s may hold %d server connections, and with %d for the migrations that is over its CONNECTION LIMIT %d",
				user, servers, migrationConns, limit)
		}
	}
	for _, role := range slices.Sorted(maps.Keys(limits)) {
		if _, found := bouncer.users[role]; !found {
			problem("role %s logs in and is no user of PgBouncer with limits of its own", role)
		}
	}

	// Every alias belongs to one user, and the console to its accounts.
	owners, hbaProblems := parseHBA(hba)
	problems = append(problems, hbaProblems...)
	for _, database := range slices.Sorted(maps.Keys(owners)) {
		_, isAlias := bouncer.databases[database]
		if !isAlias && database != consoleDatabase {
			problem("pg_hba.conf names %s, which is no alias", database)
		}
	}
	// The console is open to its accounts, every one of them, and to no
	// other user: without it the stand loses the waits of its pools.
	for _, user := range owners[consoleDatabase] {
		if !slices.Contains(statsUsers, user) {
			problem("the console is open to user %s, which is not an account of the console", user)
		}
	}
	for _, user := range statsUsers {
		if !slices.Contains(owners[consoleDatabase], user) {
			problem("the console is not open to its account %q in pg_hba.conf", user)
		}
	}
	// The aliases of a user fit into the limits of the user: an alias that
	// could take every server connection of its user would leave its other
	// aliases none.
	aliasServers, aliasClients := map[string]int{}, map[string]int{}
	for _, alias := range slices.Sorted(maps.Keys(bouncer.databases)) {
		switch users := owners[alias]; len(users) {
		case 1:
			// The owner is a role of init.sh that logs in and has a limit of
			// its own in [users]; an owner without it would leave the
			// aliases it owns limited by nothing above them.
			if _, limited := userServers[users[0]]; !limited {
				problem("alias %s belongs to %s, which is no role of init.sh that logs in with limits of its own in [users]", alias, users[0])
			}
			servers, _ := positive(bouncer.databases[alias], "max_db_connections")
			clients, _ := positive(bouncer.databases[alias], "max_db_client_connections")
			aliasServers[users[0]] += servers
			aliasClients[users[0]] += clients
		case 0:
			problem("alias %s belongs to no user in pg_hba.conf", alias)
		default:
			problem("alias %s belongs to the users %s in pg_hba.conf, want one", alias, strings.Join(users, ", "))
		}
	}
	for _, user := range slices.Sorted(maps.Keys(aliasServers)) {
		if servers, limited := userServers[user]; limited && aliasServers[user] > servers {
			problem("the aliases of user %s may hold %d server connections, the user %d", user, aliasServers[user], servers)
		}
		if clients, limited := userClients[user]; limited && aliasClients[user] > clients {
			problem("the aliases of user %s let in %d clients, the user %d", user, aliasClients[user], clients)
		}
	}
	// And the users fit into PgBouncer.
	sum := 0
	for _, clients := range userClients {
		sum += clients
	}
	if maxClientConn > 0 && sum > maxClientConn {
		problem("the users let in %d clients, max_client_conn %d", sum, maxClientConn)
	}
	return errors.Join(problems...)
}

// T-0009 AC-02, T-0010: the files of the stand keep the rules of the limits,
// and every way of breaking a rule is caught. Each row breaks one rule in a copy
// of the real files.
func TestLimitsOfTheStand(t *testing.T) {
	compose, initSh, ini, hba := readCompose(t), readFile(t, initScriptFile), readFile(t, pgbouncerFile), readFile(t, pgbouncerHBAFile)
	if err := checkLimits(compose, initSh, ini, hba); err != nil {
		t.Fatalf("the files of the stand break the rules of the limits:\n%v", err)
	}

	// The lines the rows change, as the files write them.
	const (
		walletRole        = "CREATE ROLE wallet LOGIN PASSWORD :'wallet_password' CONNECTION LIMIT 48;"
		walletAlias       = "wallet = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=10 max_db_connections=10 max_db_client_connections=40 reserve_pool_size=0 min_pool_size=0"
		loadAlias         = "wallet_load = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=28"
		workerAlias       = "wallet_worker = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=4 max_db_connections=4 max_db_client_connections=16 reserve_pool_size=0 min_pool_size=0"
		settlementsAlias  = "wallet_settlement = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=4 max_db_connections=4 max_db_client_connections=16 reserve_pool_size=0 min_pool_size=0"
		settlementAlias   = "settlement = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=10 max_db_connections=10 max_db_client_connections=40 reserve_pool_size=0 min_pool_size=0"
		walletUser        = "wallet = pool_mode=transaction max_user_connections=46 max_user_client_connections=120 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30"
		settlementUser    = "settlement = pool_mode=transaction max_user_connections=10 max_user_client_connections=40 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30"
		playerAlias       = "player = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=5 max_db_connections=5 max_db_client_connections=20 reserve_pool_size=0 min_pool_size=0"
		playerUser        = "player = pool_mode=transaction max_user_connections=5 max_user_client_connections=20 reserve_pool_size=0 query_wait_timeout=5 idle_transaction_timeout=30"
		playerHBA         = "host    player                                              player           all      scram-sha-256"
		playerRoleCap     = "CONNECTION LIMIT 7"
		walletHBA         = "host    wallet,wallet_load,wallet_settlement,wallet_worker  wallet           all      scram-sha-256"
		settlementHBA     = "host    settlement                                          settlement       all      scram-sha-256"
		consoleHBA        = "host    pgbouncer                                           pgbouncer_stats  all      scram-sha-256"
		walletAliasesHBA  = "wallet,wallet_load,wallet_settlement,wallet_worker"
		settlementRoleCap = "CONNECTION LIMIT 12"
	)
	tests := []struct {
		name string
		file string // compose, init, ini or hba
		old  string
		new  string
		want string
	}{
		{name: "a role that logs in without a connection limit", file: "init", old: " CONNECTION LIMIT 48;", new: ";", want: "role wallet logs in and has no CONNECTION LIMIT"},
		{name: "a role that logs in with no limit written as -1", file: "init", old: "CONNECTION LIMIT 48", new: "CONNECTION LIMIT -1", want: "CONNECTION LIMIT -1"},
		{name: "a second role that logs in without a limit", file: "init", old: settlementRoleCap + ";", new: ";", want: "role settlement logs in and has no CONNECTION LIMIT"},
		{name: "another role that logs in without a limit", file: "init", old: walletRole, new: walletRole + "\nCREATE ROLE ghost LOGIN PASSWORD :'ghost_password';", want: "role ghost logs in and has no CONNECTION LIMIT"},
		{name: "a role that is no user of PgBouncer", file: "ini", old: walletUser + "\n", new: "", want: "role wallet logs in and is no user of PgBouncer"},
		{name: "the role of settlement-service that is no user of PgBouncer", file: "ini", old: settlementUser + "\n", new: "", want: "role settlement logs in and is no user of PgBouncer"},
		{name: "an alias without its server limits", file: "ini", old: walletAlias, new: strings.Replace(walletAlias, " pool_size=10 max_db_connections=10", "", 1), want: "alias wallet: pool_size is not set"},
		{name: "an alias without its client limit", file: "ini", old: walletAlias, new: strings.Replace(walletAlias, " max_db_client_connections=40", "", 1), want: "alias wallet: max_db_client_connections is not set"},
		{name: "an alias whose limit is zero, which is no limit", file: "ini", old: walletAlias, new: strings.Replace(walletAlias, "max_db_connections=10", "max_db_connections=0", 1), want: "alias wallet: max_db_connections is \"0\""},
		{name: "a user without its server limit", file: "ini", old: " max_user_connections=46", new: "", want: "user wallet: max_user_connections is not set"},
		{name: "a user without its client limit", file: "ini", old: " max_user_client_connections=120", new: "", want: "user wallet: max_user_client_connections is not set"},
		{name: "a user without a wait limit", file: "ini", old: walletUser, new: strings.Replace(walletUser, " query_wait_timeout=5", "", 1), want: "user wallet: query_wait_timeout is not set"},
		{name: "a console without its client limit", file: "ini", old: "pgbouncer_stats = max_user_client_connections=5", new: "pgbouncer_stats = pool_mode=transaction", want: "user pgbouncer_stats: max_user_client_connections is not set"},
		{name: "a user with a pool size of its own", file: "ini", old: walletUser, new: walletUser + " pool_size=5", want: "user wallet sets pool_size"},
		{name: "a user PostgreSQL has no role for", file: "ini", old: walletUser, new: walletUser + "\nghost = pool_mode=transaction", want: "user ghost is neither a role"},
		{name: "session mode for all", file: "ini", old: "pool_mode = transaction", new: "pool_mode = session", want: "pool_mode of [pgbouncer] is \"session\""},
		{name: "session mode on an alias", file: "ini", old: loadAlias, new: strings.Replace(loadAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias wallet_load: pool_mode is \"session\""},
		{name: "an alias that leaves its mode to the default", file: "ini", old: loadAlias, new: strings.Replace(loadAlias, " pool_mode=transaction", "", 1), want: "alias wallet_load: pool_mode is \"\""},
		{name: "session mode on a user", file: "ini", old: walletUser, new: strings.Replace(walletUser, "pool_mode=transaction", "pool_mode=session", 1), want: "user wallet: pool_mode is \"session\""},
		{name: "a reserve for all", file: "ini", old: "reserve_pool_size = 0", new: "reserve_pool_size = 3", want: "reserve_pool_size of [pgbouncer] is \"3\""},
		{name: "a reserve on an alias", file: "ini", old: walletAlias, new: strings.Replace(walletAlias, "reserve_pool_size=0", "reserve_pool_size=2", 1), want: "alias wallet: reserve_pool_size is \"2\""},
		{name: "a reserve on a user", file: "ini", old: walletUser, new: strings.Replace(walletUser, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "user wallet: reserve_pool_size is \"1\""},
		{name: "the alias * on the stand", file: "ini", old: "\n[databases]\n", new: "\n[databases]\n" + testAlias(5, 10) + "\n", want: "the stand has the alias *"},
		{name: "limits over max_connections", file: "compose", old: "max_connections=100", new: "max_connections=50", want: "the roles may hold 67 connections and PostgreSQL has 37"},
		{name: "limits one over max_connections", file: "compose", old: "max_connections=100", new: "max_connections=79", want: "the roles may hold 67 connections and PostgreSQL has 66"},
		{name: "max_connections left to the default", file: "compose", old: `"-c", "max_connections=100", `, new: "", want: "does not set max_connections"},
		{name: "no room for the migrations", file: "init", old: "CONNECTION LIMIT 48", new: "CONNECTION LIMIT 47", want: "user wallet may hold 46 server connections"},
		{name: "no room for the migrations of settlement-service", file: "init", old: settlementRoleCap, new: "CONNECTION LIMIT 11", want: "user settlement may hold 10 server connections"},
		{name: "another image of PgBouncer", file: "compose", old: PgBouncerImage, new: "ghcr.io/cloudnative-pg/pgbouncer:1.26.1", want: "not on the image of the tests"},
		// The aliases fit into their user, the users into PgBouncer.
		{name: "the load with more server connections than its user leaves", file: "ini", old: "wallet_load = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=28 max_db_connections=28", new: "wallet_load = host=postgres port=5432 dbname=pocketbook pool_mode=transaction pool_size=32 max_db_connections=32", want: "the aliases of user wallet may hold 50 server connections, the user 46"},
		{name: "the load with as many server connections as its user", file: "ini", old: "pool_size=28 max_db_connections=28", new: "pool_size=46 max_db_connections=46", want: "the aliases of user wallet may hold 64 server connections, the user 46"},
		{name: "the load with more clients than its user leaves", file: "ini", old: "max_db_client_connections=48", new: "max_db_client_connections=50", want: "the aliases of user wallet let in 122 clients, the user 120"},
		{name: "max_client_conn below the clients of the users", file: "ini", old: "max_client_conn = 186", new: "max_client_conn = 20", want: "the users let in 185 clients, max_client_conn 20"},
		{name: "max_client_conn one below the clients of the users", file: "ini", old: "max_client_conn = 186", new: "max_client_conn = 184", want: "the users let in 185 clients, max_client_conn 184"},
		// The background of the service has an alias of its own, within the
		// limits of the user like the other two.
		{name: "the background with more server connections than its user leaves", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "pool_size=4 max_db_connections=4", "pool_size=8 max_db_connections=8", 1), want: "the aliases of user wallet may hold 50 server connections, the user 46"},
		{name: "the background with more clients than its user leaves", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "max_db_client_connections=16", "max_db_client_connections=20", 1), want: "the aliases of user wallet let in 124 clients, the user 120"},
		{name: "the background without its server limits", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, " pool_size=4 max_db_connections=4", "", 1), want: "alias wallet_worker: pool_size is not set"},
		{name: "the background without its client limit", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, " max_db_client_connections=16", "", 1), want: "alias wallet_worker: max_db_client_connections is not set"},
		{name: "session mode on the background alias", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias wallet_worker: pool_mode is \"session\""},
		{name: "a reserve on the background alias", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "alias wallet_worker: reserve_pool_size is \"1\""},
		{name: "the background alias that belongs to two users", file: "hba", old: consoleHBA, new: consoleHBA + "\nhost wallet_worker pgbouncer_stats all scram-sha-256", want: "alias wallet_worker belongs to the users wallet, pgbouncer_stats"},
		// The settlements wallet-service applies have an alias of their own
		// too (DEC-100137), within the limits of the user.
		{name: "the settlements with more server connections than their user leaves", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "pool_size=4 max_db_connections=4", "pool_size=8 max_db_connections=8", 1), want: "the aliases of user wallet may hold 50 server connections, the user 46"},
		{name: "the settlements with more clients than their user leaves", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "max_db_client_connections=16", "max_db_client_connections=20", 1), want: "the aliases of user wallet let in 124 clients, the user 120"},
		{name: "the settlements without their server limits", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, " pool_size=4 max_db_connections=4", "", 1), want: "alias wallet_settlement: pool_size is not set"},
		{name: "the settlements without their client limit", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, " max_db_client_connections=16", "", 1), want: "alias wallet_settlement: max_db_client_connections is not set"},
		{name: "session mode on the settlements alias", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias wallet_settlement: pool_mode is \"session\""},
		{name: "a reserve on the settlements alias", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "alias wallet_settlement: reserve_pool_size is \"1\""},
		{name: "the settlements alias that belongs to no user", file: "hba", old: walletAliasesHBA, new: "wallet,wallet_load,wallet_worker", want: "alias wallet_settlement belongs to no user"},
		// settlement-service has its own user and alias: it takes nothing
		// of wallet, and wallet nothing of it.
		{name: "settlement-service with more server connections than its user", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "pool_size=10 max_db_connections=10", "pool_size=12 max_db_connections=12", 1), want: "the aliases of user settlement may hold 12 server connections, the user 10"},
		{name: "settlement-service with more clients than its user", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "max_db_client_connections=40", "max_db_client_connections=44", 1), want: "the aliases of user settlement let in 44 clients, the user 40"},
		{name: "settlement-service without its server limits", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, " pool_size=10 max_db_connections=10", "", 1), want: "alias settlement: pool_size is not set"},
		{name: "settlement-service in session mode", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias settlement: pool_mode is \"session\""},
		{name: "a reserve for settlement-service", file: "ini", old: settlementUser, new: strings.Replace(settlementUser, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "user settlement: reserve_pool_size is \"1\""},
		{name: "the user of settlement-service without its server limit", file: "ini", old: settlementUser, new: strings.Replace(settlementUser, " max_user_connections=10", "", 1), want: "user settlement: max_user_connections is not set"},
		{name: "the alias of settlement-service given to wallet", file: "hba", old: settlementHBA, new: strings.Replace(settlementHBA, "settlement       all", "wallet           all", 1), want: "the aliases of user wallet may hold 56 server connections, the user 46"},
		{name: "the alias of settlement-service open to wallet as well", file: "hba", old: settlementHBA, new: strings.Replace(settlementHBA, "settlement       all", "settlement,wallet all", 1), want: "alias settlement belongs to the users settlement, wallet"},
		// player-service has its own role, user and alias (T-0015): it takes
		// nothing of wallet or settlement, and they nothing of it.
		{name: "the role of player-service without a limit", file: "init", old: " " + playerRoleCap + ";", new: ";", want: "role player logs in and has no CONNECTION LIMIT"},
		{name: "no room for the migrations of player-service", file: "init", old: playerRoleCap, new: "CONNECTION LIMIT 6", want: "user player may hold 5 server connections"},
		{name: "the role of player-service that is no user of PgBouncer", file: "ini", old: playerUser + "\n", new: "", want: "role player logs in and is no user of PgBouncer"},
		{name: "player-service with more server connections than its user", file: "ini", old: playerAlias, new: strings.Replace(playerAlias, "pool_size=5 max_db_connections=5", "pool_size=6 max_db_connections=6", 1), want: "the aliases of user player may hold 6 server connections, the user 5"},
		{name: "player-service with more clients than its user", file: "ini", old: playerAlias, new: strings.Replace(playerAlias, "max_db_client_connections=20", "max_db_client_connections=24", 1), want: "the aliases of user player let in 24 clients, the user 20"},
		{name: "player-service without its server limits", file: "ini", old: playerAlias, new: strings.Replace(playerAlias, " pool_size=5 max_db_connections=5", "", 1), want: "alias player: pool_size is not set"},
		{name: "player-service in session mode", file: "ini", old: playerAlias, new: strings.Replace(playerAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias player: pool_mode is \"session\""},
		{name: "a reserve for player-service", file: "ini", old: playerUser, new: strings.Replace(playerUser, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "user player: reserve_pool_size is \"1\""},
		{name: "the user of player-service without its server limit", file: "ini", old: playerUser, new: strings.Replace(playerUser, " max_user_connections=5", "", 1), want: "user player: max_user_connections is not set"},
		{name: "the alias of player-service given to wallet", file: "hba", old: playerHBA, new: strings.Replace(playerHBA, "player           all", "wallet           all", 1), want: "the aliases of user wallet may hold 51 server connections, the user 46"},
		{name: "the alias of player-service open to settlement as well", file: "hba", old: playerHBA, new: strings.Replace(playerHBA, "player           all", "player,settlement all", 1), want: "alias player belongs to the users player, settlement"},
		// Every alias belongs to one user.
		{name: "an alias that belongs to no user", file: "hba", old: walletAliasesHBA, new: "wallet,wallet_load,wallet_settlement", want: "alias wallet_worker belongs to no user"},
		{name: "an alias that belongs to two users", file: "hba", old: consoleHBA, new: consoleHBA + "\nhost wallet_load pgbouncer_stats all scram-sha-256", want: "alias wallet_load belongs to the users wallet, pgbouncer_stats"},
		{name: "an alias open to every user", file: "hba", old: walletHBA, new: "host    " + walletAliasesHBA + "  all  all  scram-sha-256", want: "names all"},
		{name: "a line for a database that is no alias", file: "hba", old: walletHBA, new: walletHBA + "\nhost ghost wallet all scram-sha-256", want: "pg_hba.conf names ghost, which is no alias"},
		{name: "the console open to the service", file: "hba", old: consoleHBA, new: "host pgbouncer pgbouncer_stats,wallet all scram-sha-256", want: "the console is open to user wallet"},
		{name: "the console closed", file: "hba", old: "\n" + consoleHBA, new: "", want: `the console is not open to its account "pgbouncer_stats"`},
		{name: "the console open to the service instead of its account", file: "hba", old: consoleHBA, new: "host pgbouncer wallet all scram-sha-256", want: `the console is not open to its account "pgbouncer_stats"`},
		// The owner of an alias is a role that logs in, with limits.
		{name: "an alias that belongs to a role init.sh does not create", file: "hba", old: walletHBA, new: "host    " + walletAliasesHBA + "  ghost            all      scram-sha-256", want: "alias wallet belongs to ghost, which is no role of init.sh that logs in with limits of its own"},
		{name: "an alias that belongs to the account of the console", file: "hba", old: walletHBA, new: "host    " + walletAliasesHBA + "  pgbouncer_stats  all      scram-sha-256", want: "alias wallet_load belongs to pgbouncer_stats, which is no role of init.sh"},
		{name: "a line that lets in without a password", file: "hba", old: walletHBA, new: "host " + walletAliasesHBA + " wallet all trust", want: "want host, databases, users, address and scram-sha-256"},
		{name: "passwords checked without pg_hba.conf", file: "ini", old: "auth_type = hba", new: "auth_type = scram-sha-256", want: "auth_type of [pgbouncer] is \"scram-sha-256\", want hba"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			files := map[string]*string{"compose": &compose, "init": &initSh, "ini": &ini, "hba": &hba}
			original := *files[tt.file]
			if strings.Count(original, tt.old) != 1 {
				t.Fatalf("the %s file has %d of %q, want one: the row no longer breaks what it says", tt.file, strings.Count(original, tt.old), tt.old)
			}
			*files[tt.file] = strings.Replace(original, tt.old, tt.new, 1)
			defer func() { *files[tt.file] = original }()

			err := checkLimits(compose, initSh, ini, hba)
			if err == nil {
				t.Fatal("checkLimits = nil, want the broken rule")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("checkLimits = %q, want it to say %q", err, tt.want)
			}
		})
	}
}
