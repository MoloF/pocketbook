package standtest

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Each role's connection limits are written out on every layer: CONNECTION
// LIMIT in postgres/init.sh, a user and its aliases in
// pgbouncer/pgbouncer.ini, each alias's owner in pgbouncer/pg_hba.conf and
// max_connections in compose.yaml. checkLimits reads the four files and
// names every rule they break. `make up` builds the stand from the same
// files, and CI's stand job checks the running stand again.

// The stand's files, from this package's directory.
const (
	initScriptFile   = "../../" + initScript
	pgbouncerFile    = "../../" + pgbouncerConfig
	pgbouncerHBAFile = "../../" + pgbouncerHBA
)

// migrationConns is what a role's CONNECTION LIMIT keeps above the server
// connections PgBouncer may open for it: `make migrate` connects directly.
const migrationConns = 2

// spareConns is what all the roles' limits leave free of the connections
// PostgreSQL gives roles that are not superusers.
const spareConns = 10

// pgbouncerINI is pgbouncer.ini by section. An alias and a user are lines
// of the form `name = key=value key=value`.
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
			pairs, err := parsePairs(value)
			if err != nil {
				return pgbouncerINI{}, fmt.Errorf("line %d: %w", number+1, err)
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

// parsePairs reads the `key=value key=value` of an alias or a user.
func parsePairs(value string) (map[string]string, error) {
	pairs := map[string]string{}
	for _, pair := range strings.Fields(value) {
		key, v, found := strings.Cut(pair, "=")
		if !found {
			return nil, fmt.Errorf("no `=` in %q", pair)
		}
		pairs[key] = v
	}
	return pairs, nil
}

// init.sh's roles with their options, CONNECTION LIMIT among them.
var (
	createRole      = regexp.MustCompile(`(?m)^CREATE ROLE (\w+)([^;]*);`)
	connectionLimit = regexp.MustCompile(`CONNECTION LIMIT (-?\d+)`)
	logsIn          = regexp.MustCompile(`\bLOGIN\b`)
)

// parseHBA reads pg_hba.conf into the users each database is open to. A
// line names its databases and users outright: a word that stands for more
// than itself is a problem, and so is any type but host and any method but
// scram-sha-256.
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
			if isGroupWord(name) {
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

// isGroupWord tells a pg_hba.conf word that stands for more than itself.
func isGroupWord(name string) bool {
	return slices.Contains([]string{"all", "sameuser", "samerole", "samegroup", "replication"}, name) ||
		strings.HasPrefix(name, "@") || strings.HasPrefix(name, "+")
}

// postgresSetting reads a `-c name=value` of compose.yaml's postgres command.
func postgresSetting(command []string, name string) (int, error) {
	for i, word := range command {
		if value, found := strings.CutPrefix(word, name+"="); found && i > 0 && command[i-1] == "-c" {
			return strconv.Atoi(value)
		}
	}
	return 0, fmt.Errorf("the command of postgres in compose.yaml does not set %s", name)
}

// composeCommand reads a compose.yaml service's `command:`.
func composeCommand(compose, service string) ([]string, error) {
	_, rest, found := strings.Cut(compose, "\n  "+service+":\n")
	if !found {
		return nil, fmt.Errorf("compose.yaml has no service %s", service)
	}
	for line := range strings.SplitSeq(rest, "\n") {
		// A service's keys are four spaces in; a line two spaces in belongs
		// to what follows the service.
		if len(line) > 2 && strings.HasPrefix(line, "  ") && line[2] != ' ' {
			break
		}
		if command, isCommand := strings.CutPrefix(line, "    command: "); isCommand {
			var words []string
			// The file writes the command as a bracketed list, which is JSON.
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

// limitCheck collects the limit rules the stand's files break, step by step.
type limitCheck struct {
	problems []error
	// roleLimits holds each login role's CONNECTION LIMIT.
	roleLimits map[string]int
	bouncer    pgbouncerINI
	statsUsers []string
	// userServers and userClients hold the limits of each user that has them.
	userServers map[string]int
	userClients map[string]int
}

func (c *limitCheck) add(format string, args ...any) {
	c.problems = append(c.problems, fmt.Errorf(format, args...))
}

// checkLimits returns every limit rule the four files break, or nil.
func checkLimits(compose, initScript, ini, hba string) error {
	c := &limitCheck{roleLimits: map[string]int{}, userServers: map[string]int{}, userClients: map[string]int{}}
	if !strings.Contains(compose, "\n  pgbouncer:\n    image: "+PgBouncerImage+"\n") {
		c.add("the service pgbouncer of compose.yaml is not on the image of the tests, %s", PgBouncerImage)
	}
	c.checkRoles(initScript)
	c.checkPostgresRoom(compose)

	bouncer, err := parsePgBouncerINI(ini)
	if err != nil {
		c.add("pgbouncer.ini: %v", err)
		return errors.Join(c.problems...)
	}
	c.bouncer = bouncer
	c.statsUsers = strings.Split(bouncer.settings["stats_users"], ",")
	maxClientConn := c.checkGlobalSettings()
	c.checkAliases()
	c.checkUsers()
	owners := c.checkHBA(hba)
	c.checkAliasesFitUsers(owners)
	c.checkUsersFitPgBouncer(maxClientConn)
	return errors.Join(c.problems...)
}

// checkRoles wants every role that logs in to have a limit of its own in
// PostgreSQL.
func (c *limitCheck) checkRoles(initScript string) {
	for _, role := range createRole.FindAllStringSubmatch(initScript, -1) {
		name, options := role[1], role[2]
		if !logsIn.MatchString(options) {
			continue
		}
		found := connectionLimit.FindStringSubmatch(options)
		if found == nil {
			c.add("role %s logs in and has no CONNECTION LIMIT", name)
			continue
		}
		limit, _ := strconv.Atoi(found[1])
		if limit <= 0 {
			c.add("role %s logs in with CONNECTION LIMIT %d, want a number above zero", name, limit)
			continue
		}
		c.roleLimits[name] = limit
	}
	if len(c.roleLimits) == 0 && len(c.problems) == 0 {
		c.add("init.sh creates no role that logs in")
	}
}

// checkPostgresRoom wants the roles' limits to fit into PostgreSQL with room
// to spare.
func (c *limitCheck) checkPostgresRoom(compose string) {
	command, err := composeCommand(compose, "postgres")
	if err != nil {
		c.add("%v", err)
		return
	}
	maxConnections, errMax := postgresSetting(command, "max_connections")
	reserved, errReserved := postgresSetting(command, "superuser_reserved_connections")
	if err := errors.Join(errMax, errReserved); err != nil {
		c.add("%v", err)
		return
	}
	sum := 0
	for _, limit := range c.roleLimits {
		sum += limit
	}
	if room := maxConnections - reserved - spareConns; sum > room {
		c.add("the roles may hold %d connections and PostgreSQL has %d for them: max_connections %d less superuser_reserved_connections %d less %d to spare",
			sum, room, maxConnections, reserved, spareConns)
	}
}

// checkGlobalSettings wants transaction mode, no reserve and the limits of
// [pgbouncer], and returns max_client_conn, 0 when it is not usable.
func (c *limitCheck) checkGlobalSettings() int {
	settings := c.bouncer.settings
	if mode := settings["pool_mode"]; mode != "transaction" {
		c.add("pool_mode of [pgbouncer] is %q, want transaction", mode)
	}
	if reserve := settings["reserve_pool_size"]; reserve != "0" {
		c.add("reserve_pool_size of [pgbouncer] is %q, want 0 written out", reserve)
	}
	for _, name := range []string{"default_pool_size", "query_wait_timeout"} {
		if _, err := positive(settings, name); err != nil {
			c.add("[pgbouncer]: %v", err)
		}
	}
	maxClientConn, err := positive(settings, "max_client_conn")
	if err != nil {
		c.add("[pgbouncer]: %v", err)
	}
	if auth := settings["auth_type"]; auth != "hba" || settings["auth_hba_file"] == "" {
		c.add("auth_type of [pgbouncer] is %q, want hba with auth_hba_file: pg_hba.conf binds an alias to its user", auth)
	}
	return maxClientConn
}

// checkAliases wants transaction mode, no reserve and limits written out on
// every alias, and no fallback alias on the stand.
func (c *limitCheck) checkAliases() {
	for _, alias := range slices.Sorted(maps.Keys(c.bouncer.databases)) {
		settings := c.bouncer.databases[alias]
		if alias == "*" {
			c.add("the stand has the alias *: a database without an alias of its own would get a pool")
		}
		if mode := settings["pool_mode"]; mode != "transaction" {
			c.add("alias %s: pool_mode is %q, want transaction written out", alias, mode)
		}
		if reserve := settings["reserve_pool_size"]; reserve != "0" {
			c.add("alias %s: reserve_pool_size is %q, want 0 written out", alias, reserve)
		}
		for _, name := range []string{"pool_size", "max_db_connections", "max_db_client_connections"} {
			if _, err := positive(settings, name); err != nil {
				c.add("alias %s: %v", alias, err)
			}
		}
	}
}

// checkUsers wants every role that logs in to be a PgBouncer user with
// limits of its own.
func (c *limitCheck) checkUsers() {
	for _, user := range slices.Sorted(maps.Keys(c.bouncer.users)) {
		c.checkUser(user, c.bouncer.users[user])
	}
	for _, role := range slices.Sorted(maps.Keys(c.roleLimits)) {
		if _, found := c.bouncer.users[role]; !found {
			c.add("role %s logs in and is no user of PgBouncer with limits of its own", role)
		}
	}
}

// checkUser wants a user's server connections to leave room for the
// migrations within its role's CONNECTION LIMIT, and records its limits.
func (c *limitCheck) checkUser(user string, settings map[string]string) {
	if clients, err := positive(settings, "max_user_client_connections"); err == nil {
		c.userClients[user] = clients
	}
	if slices.Contains(c.statsUsers, user) {
		if _, err := positive(settings, "max_user_client_connections"); err != nil {
			c.add("user %s: %v", user, err)
		}
		return
	}
	limit, isRole := c.roleLimits[user]
	if !isRole {
		c.add("user %s is neither a role of init.sh that logs in nor the account of the console", user)
		return
	}
	if mode := settings["pool_mode"]; mode != "transaction" {
		c.add("user %s: pool_mode is %q, want transaction written out", user, mode)
	}
	if reserve := settings["reserve_pool_size"]; reserve != "0" {
		c.add("user %s: reserve_pool_size is %q, want 0 written out", user, reserve)
	}
	if _, set := settings["pool_size"]; set {
		c.add("user %s sets pool_size: PgBouncer would give every pool of the user that size, whatever its alias says", user)
	}
	for _, name := range []string{"max_user_client_connections", "query_wait_timeout", "idle_transaction_timeout"} {
		if _, err := positive(settings, name); err != nil {
			c.add("user %s: %v", user, err)
		}
	}
	servers, err := positive(settings, "max_user_connections")
	if err != nil {
		c.add("user %s: %v", user, err)
		return
	}
	c.userServers[user] = servers
	if servers+migrationConns > limit {
		c.add("user %s may hold %d server connections, and with %d for the migrations that is over its CONNECTION LIMIT %d",
			user, servers, migrationConns, limit)
	}
}

// checkHBA wants every pg_hba.conf database to be an alias or the console,
// and the console open to all its accounts and no other user: without it
// the stand loses its pools' waits. It returns each database's users.
func (c *limitCheck) checkHBA(hba string) map[string][]string {
	owners, problems := parseHBA(hba)
	c.problems = append(c.problems, problems...)
	for _, database := range slices.Sorted(maps.Keys(owners)) {
		_, isAlias := c.bouncer.databases[database]
		if !isAlias && database != consoleDatabase {
			c.add("pg_hba.conf names %s, which is no alias", database)
		}
	}
	for _, user := range owners[consoleDatabase] {
		if !slices.Contains(c.statsUsers, user) {
			c.add("the console is open to user %s, which is not an account of the console", user)
		}
	}
	for _, user := range c.statsUsers {
		if !slices.Contains(owners[consoleDatabase], user) {
			c.add("the console is not open to its account %q in pg_hba.conf", user)
		}
	}
	return owners
}

// checkAliasesFitUsers wants every alias to belong to one user and a user's
// aliases to fit into its limits: an alias that could take all its user's
// server connections would leave the user's other aliases none.
func (c *limitCheck) checkAliasesFitUsers(owners map[string][]string) {
	aliasServers, aliasClients := map[string]int{}, map[string]int{}
	for _, alias := range slices.Sorted(maps.Keys(c.bouncer.databases)) {
		switch users := owners[alias]; len(users) {
		case 1:
			// An owner without limits of its own in [users] would leave its
			// aliases limited by nothing above them.
			if _, limited := c.userServers[users[0]]; !limited {
				c.add("alias %s belongs to %s, which is no role of init.sh that logs in with limits of its own in [users]", alias, users[0])
			}
			servers, _ := positive(c.bouncer.databases[alias], "max_db_connections")
			clients, _ := positive(c.bouncer.databases[alias], "max_db_client_connections")
			aliasServers[users[0]] += servers
			aliasClients[users[0]] += clients
		case 0:
			c.add("alias %s belongs to no user in pg_hba.conf", alias)
		default:
			c.add("alias %s belongs to the users %s in pg_hba.conf, want one", alias, strings.Join(users, ", "))
		}
	}
	for _, user := range slices.Sorted(maps.Keys(aliasServers)) {
		if servers, limited := c.userServers[user]; limited && aliasServers[user] > servers {
			c.add("the aliases of user %s may hold %d server connections, the user %d", user, aliasServers[user], servers)
		}
		if clients, limited := c.userClients[user]; limited && aliasClients[user] > clients {
			c.add("the aliases of user %s let in %d clients, the user %d", user, aliasClients[user], clients)
		}
	}
}

// checkUsersFitPgBouncer wants the users' clients to fit into
// max_client_conn.
func (c *limitCheck) checkUsersFitPgBouncer(maxClientConn int) {
	sum := 0
	for _, clients := range c.userClients {
		sum += clients
	}
	if maxClientConn > 0 && sum > maxClientConn {
		c.add("the users let in %d clients, max_client_conn %d", sum, maxClientConn)
	}
}

// The stand's files keep the limit rules, and each way to break a rule is
// caught: every row breaks one rule in a copy of the real files.
func TestPgBouncerConfig_limits(t *testing.T) {
	files := map[string]string{
		"compose": readCompose(t),
		"init":    readFile(t, initScriptFile),
		"ini":     readFile(t, pgbouncerFile),
		"hba":     readFile(t, pgbouncerHBAFile),
	}
	check := func(files map[string]string) error {
		return checkLimits(files["compose"], files["init"], files["ini"], files["hba"])
	}
	if err := check(files); err != nil {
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
	edits := []fileEdit{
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
		// The service's background has an alias of its own, within the
		// user's limits like the other two.
		{name: "the background with more server connections than its user leaves", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "pool_size=4 max_db_connections=4", "pool_size=8 max_db_connections=8", 1), want: "the aliases of user wallet may hold 50 server connections, the user 46"},
		{name: "the background with more clients than its user leaves", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "max_db_client_connections=16", "max_db_client_connections=20", 1), want: "the aliases of user wallet let in 124 clients, the user 120"},
		{name: "the background without its server limits", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, " pool_size=4 max_db_connections=4", "", 1), want: "alias wallet_worker: pool_size is not set"},
		{name: "the background without its client limit", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, " max_db_client_connections=16", "", 1), want: "alias wallet_worker: max_db_client_connections is not set"},
		{name: "session mode on the background alias", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias wallet_worker: pool_mode is \"session\""},
		{name: "a reserve on the background alias", file: "ini", old: workerAlias, new: strings.Replace(workerAlias, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "alias wallet_worker: reserve_pool_size is \"1\""},
		{name: "the background alias that belongs to two users", file: "hba", old: consoleHBA, new: consoleHBA + "\nhost wallet_worker pgbouncer_stats all scram-sha-256", want: "alias wallet_worker belongs to the users wallet, pgbouncer_stats"},
		// The settlements wallet-service applies have an alias of their own
		// too, within the user's limits.
		{name: "the settlements with more server connections than their user leaves", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "pool_size=4 max_db_connections=4", "pool_size=8 max_db_connections=8", 1), want: "the aliases of user wallet may hold 50 server connections, the user 46"},
		{name: "the settlements with more clients than their user leaves", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "max_db_client_connections=16", "max_db_client_connections=20", 1), want: "the aliases of user wallet let in 124 clients, the user 120"},
		{name: "the settlements without their server limits", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, " pool_size=4 max_db_connections=4", "", 1), want: "alias wallet_settlement: pool_size is not set"},
		{name: "the settlements without their client limit", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, " max_db_client_connections=16", "", 1), want: "alias wallet_settlement: max_db_client_connections is not set"},
		{name: "session mode on the settlements alias", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias wallet_settlement: pool_mode is \"session\""},
		{name: "a reserve on the settlements alias", file: "ini", old: settlementsAlias, new: strings.Replace(settlementsAlias, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "alias wallet_settlement: reserve_pool_size is \"1\""},
		{name: "the settlements alias that belongs to no user", file: "hba", old: walletAliasesHBA, new: "wallet,wallet_load,wallet_worker", want: "alias wallet_settlement belongs to no user"},
		// settlement-service has its own user and alias: it takes nothing
		// from wallet, and wallet nothing from it.
		{name: "settlement-service with more server connections than its user", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "pool_size=10 max_db_connections=10", "pool_size=12 max_db_connections=12", 1), want: "the aliases of user settlement may hold 12 server connections, the user 10"},
		{name: "settlement-service with more clients than its user", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "max_db_client_connections=40", "max_db_client_connections=44", 1), want: "the aliases of user settlement let in 44 clients, the user 40"},
		{name: "settlement-service without its server limits", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, " pool_size=10 max_db_connections=10", "", 1), want: "alias settlement: pool_size is not set"},
		{name: "settlement-service in session mode", file: "ini", old: settlementAlias, new: strings.Replace(settlementAlias, "pool_mode=transaction", "pool_mode=session", 1), want: "alias settlement: pool_mode is \"session\""},
		{name: "a reserve for settlement-service", file: "ini", old: settlementUser, new: strings.Replace(settlementUser, "reserve_pool_size=0", "reserve_pool_size=1", 1), want: "user settlement: reserve_pool_size is \"1\""},
		{name: "the user of settlement-service without its server limit", file: "ini", old: settlementUser, new: strings.Replace(settlementUser, " max_user_connections=10", "", 1), want: "user settlement: max_user_connections is not set"},
		{name: "the alias of settlement-service given to wallet", file: "hba", old: settlementHBA, new: strings.Replace(settlementHBA, "settlement       all", "wallet           all", 1), want: "the aliases of user wallet may hold 56 server connections, the user 46"},
		{name: "the alias of settlement-service open to wallet as well", file: "hba", old: settlementHBA, new: strings.Replace(settlementHBA, "settlement       all", "settlement,wallet all", 1), want: "alias settlement belongs to the users settlement, wallet"},
		// player-service has its own role, user and alias: it takes nothing
		// from wallet or settlement, and they nothing from it.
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
		// An alias's owner is a role that logs in, with limits.
		{name: "an alias that belongs to a role init.sh does not create", file: "hba", old: walletHBA, new: "host    " + walletAliasesHBA + "  ghost            all      scram-sha-256", want: "alias wallet belongs to ghost, which is no role of init.sh that logs in with limits of its own"},
		{name: "an alias that belongs to the account of the console", file: "hba", old: walletHBA, new: "host    " + walletAliasesHBA + "  pgbouncer_stats  all      scram-sha-256", want: "alias wallet_load belongs to pgbouncer_stats, which is no role of init.sh"},
		{name: "a line that lets in without a password", file: "hba", old: walletHBA, new: "host " + walletAliasesHBA + " wallet all trust", want: "want host, databases, users, address and scram-sha-256"},
		{name: "passwords checked without pg_hba.conf", file: "ini", old: "auth_type = hba", new: "auth_type = scram-sha-256", want: "auth_type of [pgbouncer] is \"scram-sha-256\", want hba"},
	}
	checkCatches(t, check, files, edits)
}
