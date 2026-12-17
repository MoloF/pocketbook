package standtest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// The stand's Redis is one server for every program that needs Redis, with
// limits held in common. The users keep the programs apart: each has its own
// key pattern, command list and client pool. checkRedisLimits reads the four
// files that say so, compose.yaml, redis/redis.conf, redis/users.acl and
// .env.example, and names every rule they break. `make up` builds the stand
// from the same files, and CI's stand job checks the running server again.

// The stand's Redis files, from this package's directory.
const (
	redisConfFile  = "../../" + redisConfig
	redisUsersFile = "../../" + redisUsers
	redisStartFile = "../../" + redisStart
	envExampleFile = "../../.env.example"
)

// redisSpareClients is what all the users' client pools leave free of
// maxclients: compose.yaml's healthcheck, the redis-cli CI's stand job asks
// the server with, and a look at the running server.
const redisSpareClients = 4

// parseRedisConf reads redis.conf's directives: a directive's name and the
// rest of its line, once per line it is written on, because
// client-output-buffer-limit is written once per client class.
func parseRedisConf(text string) (map[string][]string, error) {
	directives := map[string][]string{}
	for number, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, found := strings.Cut(line, " ")
		if !found {
			return nil, fmt.Errorf("line %d: %q says nothing", number+1, line)
		}
		directives[name] = append(directives[name], strings.TrimSpace(value))
	}
	return directives, nil
}

// redisSetting returns a directive's value when the file writes it on
// exactly one line, else "".
func redisSetting(directives map[string][]string, name string) string {
	if values := directives[name]; len(values) == 1 {
		return values[0]
	}
	return ""
}

// parseEnvExample reads .env.example's values: the file keeps one
// KEY=value on a line.
func parseEnvExample(text string) map[string]string {
	values := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if name, value, found := strings.Cut(line, "="); found {
			values[name] = value
		}
	}
	return values
}

// redisUserRights are every stand user's rights, written out: its users.acl
// rules but its password, word for word and in order, which is their
// meaning. A user, key pattern or command more or fewer has to change this
// table too, so that a right is given on purpose and not by a file edit
// alone; CI's stand job asks the running server for the same.
var redisUserRights = map[string][]string{
	"default":   {"on", "nopass", "resetkeys", "resetchannels", "-@all", "+ping"},
	"line":      {"on", "resetkeys", "~catalog:*", "resetchannels", "-@all", "+ping", "+get", "+set", "+del", "+multi", "+exec", "+discard"},
	"line_load": {"on", "resetkeys", "~catalog:*", "resetchannels", "-@all", "+ping", "+get", "+mget", "+info"},
	"bff":       {"on", "resetkeys", "%R~catalog:*", "~ratelimit:*", "resetchannels", "-@all", "+ping", "+get", "+mget", "+incr", "+pexpire", "+multi", "+exec", "+discard"},
	"admin":     {"on", "~*", "&*", "+@all"},
}

// redisCheck collects the rules the stand's Redis files break.
type redisCheck struct {
	problems []error
}

func (c *redisCheck) add(format string, args ...any) {
	c.problems = append(c.problems, fmt.Errorf(format, args...))
}

// checkRedisLimits returns every rule of the stand's Redis that the four
// files break, or nil.
func checkRedisLimits(compose, conf, acl, env string) error {
	c := &redisCheck{}
	if !strings.Contains(compose, "\n  redis:\n    image: "+RedisImage+"\n") {
		c.add("the service redis of compose.yaml is not on the image of the tests, %s", RedisImage)
	}

	directives, err := parseRedisConf(conf)
	if err != nil {
		c.add("redis.conf: %v", err)
		return errors.Join(c.problems...)
	}
	maxClients := c.checkServer(directives)
	c.checkOutputBuffer(directives)

	users, err := parseACL(acl)
	if err != nil {
		c.add("users.acl: %v", err)
		return errors.Join(c.problems...)
	}
	pools := c.checkUsers(users, parseEnvExample(env))
	// And the pools fit into the server, with room to spare.
	if room := maxClients - redisSpareClients; maxClients > 0 && pools > room {
		c.add("the pools of the users hold %d clients and maxclients %d leaves %d, once %d are kept free", pools, maxClients, room, redisSpareClients)
	}
	return errors.Join(c.problems...)
}

// checkServer wants the server's limits written out and nothing kept, and
// returns maxclients, 0 when it is not usable.
func (c *redisCheck) checkServer(directives map[string][]string) int {
	// Without the limits of clients and memory the server takes both until
	// the machine has none left.
	maxClients, err := strconv.Atoi(redisSetting(directives, "maxclients"))
	if err != nil || maxClients <= 0 {
		c.add("maxclients is %q, want a number above zero", redisSetting(directives, "maxclients"))
		maxClients = 0
	}
	if memory := redisSetting(directives, "maxmemory"); memory == "" || memory == "0" {
		c.add("maxmemory is %q, want a size above zero: 0 is no limit", memory)
	}
	// Nothing is evicted to make room: a write that no longer fits is
	// refused with an error, while an eviction would leave a catalog quietly
	// missing keys, which reads as a line that merely has none.
	if policy := redisSetting(directives, "maxmemory-policy"); policy != "noeviction" {
		c.add("maxmemory-policy is %q, want noeviction", policy)
	}
	// Nothing is kept between runs, as nowhere on the stand.
	if save := redisSetting(directives, "save"); save != `""` {
		c.add(`save is %q, want "" written out: the stand keeps nothing between runs`, save)
	}
	if appendonly := redisSetting(directives, "appendonly"); appendonly != "no" {
		c.add("appendonly is %q, want no: the stand keeps nothing between runs", appendonly)
	}
	return maxClients
}

// checkOutputBuffer wants the answers the server holds for a client that
// stopped reading them bounded, so that client is cut off.
func (c *redisCheck) checkOutputBuffer(directives map[string][]string) {
	normal := ""
	for _, limit := range directives["client-output-buffer-limit"] {
		if class, limits, found := strings.Cut(limit, " "); found && class == "normal" {
			normal = limits
		}
	}
	switch fields := strings.Fields(normal); {
	case len(fields) != 3:
		c.add("client-output-buffer-limit of the normal clients is %q, want a hard limit, a soft limit and the seconds of the soft one", normal)
	case fields[0] == "0":
		c.add("client-output-buffer-limit of the normal clients is %q: a hard limit of 0 is no limit", normal)
	}
}

// checkUsers checks each user's rights, access and credentials, and returns
// the sum of their pools.
func (c *redisCheck) checkUsers(users []aclUser, values map[string]string) int {
	pools := 0
	names := make([]string, 0, len(users))
	for _, user := range users {
		names = append(names, user.Name)
		if want, known := redisUserRights[user.Name]; !known {
			c.add("user %s is not a user of the stand: the rights of every user are written out in redisUserRights", user.Name)
		} else if got := user.rights(); !slices.Equal(got, want) {
			c.add("user %s has the rights %v, want exactly %v", user.Name, got, want)
		}
		if c.checkAccess(user) {
			pools += c.checkCredentials(user, values)
		}
	}
	for _, name := range []string{"default", redisAdminUser} {
		if !slices.Contains(names, name) {
			c.add("users.acl declares no user %s", name)
		}
	}
	return pools
}

// checkAccess wants the default user to ping and do nothing else, and a
// program's user to get its own key pattern and commands, written out. It
// reports whether the user logs in with a password.
func (c *redisCheck) checkAccess(user aclUser) bool {
	switch user.Name {
	case "default":
		c.checkDefaultUser(user)
		return false
	case redisAdminUser:
		// The tests' and CI's user: the one with every key and every
		// command, which is what it is for.
	default:
		c.checkProgramUser(user)
	}
	return true
}

// checkDefaultUser wants the default user, which a client that sends no
// name logs in as, to do nothing but PING: it has no password, because
// compose.yaml's healthcheck pings without one.
func (c *redisCheck) checkDefaultUser(user aclUser) {
	want := []string{"-@all", "+ping"}
	if commands := user.commands(); !slices.Equal(commands, want) {
		c.add("user default has the commands %v, want %v: it has no password, and PING is all the healthcheck needs", commands, want)
	}
	if user.everyKey() || len(user.keyPatterns()) > 0 {
		c.add("user default may touch the keys %v, want none: it pings and reads nothing", user.keyPatterns())
	}
	if user.everyChannel() || len(user.channelPatterns()) > 0 {
		c.add("user default may use the channels %v, want none", user.channelPatterns())
	}
}

func (c *redisCheck) checkProgramUser(user aclUser) {
	if user.everyCommand() {
		c.add("user %s may run every command: a program of the project gets the commands it needs, written out", user.Name)
	}
	if user.everyKey() {
		c.add("user %s may touch every key: a program of the project gets a pattern of its own", user.Name)
	}
	if len(user.keyPatterns()) == 0 {
		c.add("user %s has no pattern of keys", user.Name)
	}
	if user.everyChannel() || len(user.channelPatterns()) > 0 {
		c.add("user %s may use the channels %v, want none: nothing of the project uses pub/sub", user.Name, user.channelPatterns())
	}
}

// checkCredentials wants a user's password and pool in .env, both named
// after the user, and returns the pool's size, 0 when it is not usable.
func (c *redisCheck) checkCredentials(user aclUser, values map[string]string) int {
	variable := strings.ToUpper(user.Name) + "_REDIS_PASSWORD"
	for _, rule := range user.Rules {
		if _, isPlaceholder := passwordVariable(rule); isPlaceholder || !setsPassword(rule) {
			continue
		}
		c.add("user %s: the rule %s sets a password of its own, want the placeholder >@%s@: a password of the stand lives in .env", user.Name, rule, variable)
	}
	if user.Password != variable {
		c.add("user %s takes its password from %q, want the variable %s", user.Name, user.Password, variable)
	}
	if values[variable] == "" {
		c.add(".env.example does not set %s", variable)
	}
	pool := strings.ToUpper(user.Name) + "_REDIS_POOL_SIZE"
	size, err := strconv.Atoi(values[pool])
	if err != nil || size <= 0 {
		c.add(".env.example sets %s to %q, want a number above zero: the pools of the users are counted against maxclients", pool, values[pool])
		return 0
	}
	return size
}

// The stand's Redis files keep the rules of the one shared server, and each
// way to break a rule is caught: every row breaks one rule in a copy of the
// real files.
func TestRedisConfig_limits(t *testing.T) {
	files := map[string]string{
		"compose": readCompose(t),
		"conf":    readFile(t, redisConfFile),
		"acl":     readFile(t, redisUsersFile),
		"env":     readFile(t, envExampleFile),
	}
	check := func(files map[string]string) error {
		return checkRedisLimits(files["compose"], files["conf"], files["acl"], files["env"])
	}
	if err := check(files); err != nil {
		t.Fatalf("the files of the Redis of the stand break its rules:\n%v", err)
	}

	// The lines the rows change, as the files write them.
	const (
		defaultUser  = "user default on nopass resetkeys resetchannels -@all +ping"
		lineUser     = "user line on >@LINE_REDIS_PASSWORD@ resetkeys ~catalog:* resetchannels -@all +ping +get +set +del +multi +exec +discard"
		lineLoadUser = "user line_load on >@LINE_LOAD_REDIS_PASSWORD@ resetkeys ~catalog:* resetchannels -@all +ping +get +mget +info"
		bffUser      = "user bff on >@BFF_REDIS_PASSWORD@ resetkeys %R~catalog:* ~ratelimit:* resetchannels -@all +ping +get +mget +incr +pexpire +multi +exec +discard"
		adminUser    = "user admin on >@ADMIN_REDIS_PASSWORD@ ~* &* +@all"
		bufferLimit  = "client-output-buffer-limit normal 16mb 8mb 30"
	)
	edits := []fileEdit{
		{name: "no limit of clients", file: "conf", old: "maxclients 32\n", new: "", want: `maxclients is "", want a number above zero`},
		{name: "a limit of clients that is no limit", file: "conf", old: "maxclients 32", new: "maxclients 0", want: `maxclients is "0"`},
		{name: "no limit of memory", file: "conf", old: "maxmemory 64mb\n", new: "", want: `maxmemory is "", want a size above zero`},
		{name: "a limit of memory that is no limit", file: "conf", old: "maxmemory 64mb", new: "maxmemory 0", want: `maxmemory is "0"`},
		{name: "keys thrown away to make room", file: "conf", old: "maxmemory-policy noeviction", new: "maxmemory-policy allkeys-lru", want: `maxmemory-policy is "allkeys-lru"`},
		{name: "no policy of its own", file: "conf", old: "maxmemory-policy noeviction\n", new: "", want: `maxmemory-policy is ""`},
		{name: "snapshots of the data", file: "conf", old: `save ""`, new: "save 900 1", want: `save is "900 1"`},
		{name: "an append-only file", file: "conf", old: "appendonly no", new: "appendonly yes", want: `appendonly is "yes"`},
		{name: "no limit on the answers held for a client", file: "conf", old: bufferLimit + "\n", new: "", want: `client-output-buffer-limit of the normal clients is ""`},
		{name: "a hard limit on them that is no limit", file: "conf", old: bufferLimit, new: "client-output-buffer-limit normal 0 8mb 30", want: "a hard limit of 0 is no limit"},
		{name: "the limits of another class of clients only", file: "conf", old: bufferLimit, new: "client-output-buffer-limit pubsub 16mb 8mb 30", want: `client-output-buffer-limit of the normal clients is ""`},
		// The default user pings and does nothing else: it has no password.
		{name: "the default user with a command of its own", file: "acl", old: defaultUser, new: defaultUser + " +get", want: "user default has the commands"},
		{name: "the default user with every command", file: "acl", old: defaultUser, new: defaultUser + " +@all", want: "user default has the commands"},
		{name: "the default user with a key", file: "acl", old: defaultUser, new: defaultUser + " ~catalog:*", want: "user default may touch the keys"},
		{name: "the default user with every key", file: "acl", old: defaultUser, new: defaultUser + " ~*", want: "user default may touch the keys"},
		{name: "the default user with a channel", file: "acl", old: defaultUser, new: defaultUser + " &events", want: "user default may use the channels"},
		{name: "the default user taken away", file: "acl", old: defaultUser + "\n", new: "", want: "users.acl declares no user default"},
		// A program's user: its keys and commands, and no more.
		{name: "a user without a pattern of keys", file: "acl", old: lineUser, new: strings.Replace(lineUser, " ~catalog:*", "", 1), want: "user line has no pattern of keys"},
		{name: "a user with every key", file: "acl", old: lineUser, new: strings.Replace(lineUser, "~catalog:*", "~*", 1), want: "user line may touch every key"},
		{name: "a user with every key written as allkeys", file: "acl", old: lineUser, new: strings.Replace(lineUser, "~catalog:*", "allkeys", 1), want: "user line may touch every key"},
		{name: "a user with every command", file: "acl", old: lineUser, new: lineUser + " +@all", want: "user line may run every command"},
		{name: "a user with every command written as allcommands", file: "acl", old: lineUser, new: lineUser + " allcommands", want: "user line may run every command"},
		{name: "a user with a channel", file: "acl", old: lineLoadUser, new: lineLoadUser + " &events", want: "user line_load may use the channels"},
		{name: "a user with a password written out", file: "acl", old: lineUser, new: strings.Replace(lineUser, ">@LINE_REDIS_PASSWORD@", ">line", 1), want: "the rule >line sets a password of its own"},
		{name: "a user whose password is in another variable", file: "acl", old: lineUser, new: strings.Replace(lineUser, ">@LINE_REDIS_PASSWORD@", ">@REDIS_PASSWORD@", 1), want: `user line takes its password from "REDIS_PASSWORD", want the variable LINE_REDIS_PASSWORD`},
		{name: "a second user of the same program", file: "acl", old: lineUser, new: lineUser + "\nuser line_worker on >@LINE_WORKER_REDIS_PASSWORD@ resetkeys ~catalog:* resetchannels -@all +get", want: ".env.example does not set LINE_WORKER_REDIS_PASSWORD"},
		{name: "the admin user taken away", file: "acl", old: "\n" + adminUser, new: "", want: "users.acl declares no user admin"},
		// Every user's rights are exactly the table's: a command, key
		// pattern or user more is caught although no rule above forbids it.
		{name: "a command more for a user", file: "acl", old: lineUser, new: lineUser + " +keys", want: "user line has the rights"},
		{name: "a command fewer for a user", file: "acl", old: lineUser, new: strings.Replace(lineUser, " +discard", "", 1), want: "user line has the rights"},
		{name: "a pattern of keys more for a user", file: "acl", old: lineLoadUser, new: strings.Replace(lineLoadUser, "~catalog:*", "~catalog:* ~player:*", 1), want: "user line_load has the rights"},
		{name: "another pattern of keys", file: "acl", old: lineUser, new: strings.Replace(lineUser, "~catalog:*", "~catalog*", 1), want: "user line has the rights"},
		{name: "a user the stand does not have", file: "acl", old: adminUser, new: adminUser + "\nuser realtime on >@REALTIME_REDIS_PASSWORD@ resetkeys ~catalog:* resetchannels -@all +get", want: "user realtime is not a user of the stand"},
		// BFF reads the catalog and keeps its counters, and no more.
		{name: "bff with a command more", file: "acl", old: bffUser, new: bffUser + " +set", want: "user bff has the rights"},
		{name: "bff writing the catalog", file: "acl", old: bffUser, new: strings.Replace(bffUser, "%R~catalog:*", "~catalog:*", 1), want: "user bff has the rights"},
		{name: "bff without its counters", file: "acl", old: bffUser, new: strings.Replace(bffUser, " ~ratelimit:*", "", 1), want: "user bff has the rights"},
		{name: "bff without a password", file: "acl", old: bffUser, new: strings.Replace(bffUser, ">@BFF_REDIS_PASSWORD@", "nopass", 1), want: "user bff takes its password from \"\", want the variable BFF_REDIS_PASSWORD"},
		{name: "bff without its password in .env.example", file: "env", old: "BFF_REDIS_PASSWORD=bff\n", new: "", want: ".env.example does not set BFF_REDIS_PASSWORD"},
		{name: "bff without its pool", file: "env", old: "BFF_REDIS_POOL_SIZE=8\n", new: "", want: `.env.example sets BFF_REDIS_POOL_SIZE to ""`},
		{name: "bff with a pool that is no pool", file: "env", old: "BFF_REDIS_POOL_SIZE=8", new: "BFF_REDIS_POOL_SIZE=0", want: `.env.example sets BFF_REDIS_POOL_SIZE to "0"`},
		{name: "the pool of bff over the clients of the server", file: "env", old: "BFF_REDIS_POOL_SIZE=8", new: "BFF_REDIS_POOL_SIZE=22", want: "the pools of the users hold 29 clients and maxclients 32 leaves 28"},
		// The users' passwords and pools are in .env.example, and the pools
		// fit into maxclients.
		{name: "a user without its password in .env.example", file: "env", old: "LINE_REDIS_PASSWORD=line\n", new: "", want: ".env.example does not set LINE_REDIS_PASSWORD"},
		{name: "a user without its pool in .env.example", file: "env", old: "LINE_REDIS_POOL_SIZE=4\n", new: "", want: `.env.example sets LINE_REDIS_POOL_SIZE to ""`},
		{name: "a pool that is no pool", file: "env", old: "LINE_REDIS_POOL_SIZE=4", new: "LINE_REDIS_POOL_SIZE=0", want: `.env.example sets LINE_REDIS_POOL_SIZE to "0"`},
		{name: "pools over the clients of the server", file: "env", old: "LINE_REDIS_POOL_SIZE=4", new: "LINE_REDIS_POOL_SIZE=18", want: "the pools of the users hold 29 clients and maxclients 32 leaves 28"},
		{name: "pools that take the room kept free", file: "env", old: "LINE_REDIS_POOL_SIZE=4", new: "LINE_REDIS_POOL_SIZE=21", want: "the pools of the users hold 32 clients"},
		{name: "another image of Redis", file: "compose", old: RedisImage, new: "redis:8.12", want: "not on the image of the tests"},
	}
	checkCatches(t, check, files, edits)
}

// The tests' Redis starts as compose.yaml starts the stand's: the same
// script, the same files where compose.yaml mounts them and the passwords in
// the same variables. A change to one and not the other fails here.
func TestStartRedis(t *testing.T) {
	compose := readCompose(t)
	_, service, found := strings.Cut(compose, "\n  redis:\n")
	if !found {
		t.Fatalf("%s has no service redis", composeFile)
	}
	service, _, _ = strings.Cut(service, "\n\n")
	for _, line := range []string{
		`    entrypoint: ["sh", "` + redisStartPath + `"]`,
		"      - ./redis/redis.conf:" + redisConfigPath + ":ro",
		"      - ./redis/users.acl:" + redisUsersPath + ":ro",
		"      - ./redis/start.sh:" + redisStartPath + ":ro",
	} {
		if !strings.Contains(service, line+"\n") {
			t.Errorf("the service redis of %s has no line %q: the tests start Redis another way", composeFile, strings.TrimSpace(line))
		}
	}

	// The passwords reach start.sh in the variables users.acl names, on the
	// stand and in the tests alike.
	users, err := parseACL(readFile(t, redisUsersFile))
	if err != nil {
		t.Fatalf("%s: %v", redisUsersFile, err)
	}
	var ofTheTemplate []string
	for _, user := range users {
		if user.Password != "" {
			ofTheTemplate = append(ofTheTemplate, user.Password)
		}
	}
	slices.Sort(ofTheTemplate)
	ofTheStand := slices.Sorted(maps.Keys(composeEnvironment(t, compose, "redis")))
	if !slices.Equal(ofTheStand, ofTheTemplate) {
		t.Errorf("start.sh gets %v on the stand and %v in users.acl", ofTheStand, ofTheTemplate)
	}

	// The server reads the file start.sh renders.
	if conf := readFile(t, redisConfFile); !strings.Contains(conf, "\naclfile "+redisACLFilePath+"\n") {
		t.Errorf("%s does not read its users from %s", redisConfFile, redisACLFilePath)
	}
	if script := readFile(t, redisStartFile); !strings.Contains(script, "\nacl_file="+redisACLFilePath+"\n") {
		t.Errorf("%s does not render the users into %s", redisStartFile, redisACLFilePath)
	}
	if script := readFile(t, redisStartFile); !strings.Contains(script, "\nconfig="+redisConfigPath+"\n") {
		t.Errorf("%s does not start the server with %s", redisStartFile, redisConfigPath)
	}
}

// The running server gives every user the rights users.acl writes down and
// no others, and runs with redis.conf's limits. TestRedisConfig_limits checks
// the files; this test asks a server.
//
// Each row gets a client of its own, so the handshake runs in each: the user
// and its password travel in the HELLO that opens the connection, and HELLO
// needs no permission, because the server answers it before it knows the
// user. A permission missing from users.acl would show here as a connection
// that cannot be opened at all.
func TestStartRedis_userRights(t *testing.T) {
	stand := startStand(t, Config{RepoRoot: repoRoot, Redis: true})
	ctx := context.Background()
	checkServerLimits(ctx, t, stand.redis.admin)

	commands := []userCommand{
		{name: "line pings", user: "line", run: func(ctx context.Context, c *redis.Client) error {
			return c.Ping(ctx).Err()
		}},
		{name: "line reads a key of the catalog", user: "line", run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "catalog:event:1").Err()
		}},
		{name: "line writes a key of the catalog", user: "line", run: func(ctx context.Context, c *redis.Client) error {
			return c.Set(ctx, "catalog:event:2", "{}", 0).Err()
		}},
		{name: "line takes a key of the catalog away", user: "line", run: func(ctx context.Context, c *redis.Client) error {
			return c.Del(ctx, "catalog:event:1").Err()
		}},
		{name: "line writes two keys of the catalog in one transaction", user: "line", run: func(ctx context.Context, c *redis.Client) error {
			_, err := c.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Set(ctx, "catalog:event:1", "{}", 0)
				pipe.Del(ctx, "catalog:event:2")
				return nil
			})
			return err
		}},
		{name: "line writes a key outside the catalog", user: "line", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Set(ctx, "other:1", "{}", 0).Err()
		}},
		{name: "line reads a key outside the catalog", user: "line", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "other:1").Err()
		}},
		{name: "line clears the server", user: "line", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.FlushAll(ctx).Err()
		}},
		{name: "line reads the configuration of the server", user: "line", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.ConfigGet(ctx, "maxmemory").Err()
		}},
		{name: "the load harness reads a key of the catalog", user: "line_load", run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "catalog:event:1").Err()
		}},
		{name: "the load harness reads several keys at once", user: "line_load", run: func(ctx context.Context, c *redis.Client) error {
			return c.MGet(ctx, "catalog:event:1", "catalog:event:2").Err()
		}},
		// The server's memory is a load-run budget, and the harness reads
		// used_memory from INFO at every sample.
		{name: "the load harness reads the memory of the server", user: "line_load", run: func(ctx context.Context, c *redis.Client) error {
			memory, err := c.Info(ctx, "memory").Result()
			if err == nil && !strings.Contains(memory, "used_memory:") {
				return fmt.Errorf("INFO memory says nothing about used_memory: %q", memory)
			}
			return err
		}},
		{name: "the load harness writes a key of the catalog", user: "line_load", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Set(ctx, "catalog:event:1", "{}", 0).Err()
		}},
		{name: "the load harness takes a key of the catalog away", user: "line_load", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Del(ctx, "catalog:event:1").Err()
		}},
		{name: "the load harness clears the server", user: "line_load", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.FlushAll(ctx).Err()
		}},
		{name: "the load harness reads the configuration of the server", user: "line_load", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.ConfigGet(ctx, "maxmemory").Err()
		}},
		// BFF reads the catalog and never writes it; its own keys are the
		// rate-limit counters.
		{name: "bff reads a key of the catalog", user: "bff", run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "catalog:event:1").Err()
		}},
		{name: "bff reads several keys of the catalog at once", user: "bff", run: func(ctx context.Context, c *redis.Client) error {
			return c.MGet(ctx, "catalog:event:1", "catalog:event:2").Err()
		}},
		{name: "bff counts a request and sets the expiry of its counter in one transaction", user: "bff", run: func(ctx context.Context, c *redis.Client) error {
			_, err := c.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
				pipe.Incr(ctx, "ratelimit:player:1")
				pipe.PExpire(ctx, "ratelimit:player:1", 2*time.Second)
				return nil
			})
			return err
		}},
		{name: "bff writes a key of the catalog", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Set(ctx, "catalog:event:1", "{}", 0).Err()
		}},
		{name: "bff counts on a key of the catalog", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Incr(ctx, "catalog:event:1").Err()
		}},
		{name: "bff reads a key outside its patterns", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "other:1").Err()
		}},
		{name: "bff counts on a key outside its patterns", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Incr(ctx, "other:1").Err()
		}},
		{name: "bff writes a counter outright", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Set(ctx, "ratelimit:player:1", "0", 0).Err()
		}},
		{name: "bff clears the server", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.FlushAll(ctx).Err()
		}},
		{name: "bff reads the configuration of the server", user: "bff", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.ConfigGet(ctx, "maxmemory").Err()
		}},
		{name: "the default user pings", run: func(ctx context.Context, c *redis.Client) error {
			return c.Ping(ctx).Err()
		}},
		{name: "the default user reads a key of the catalog", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.Get(ctx, "catalog:event:1").Err()
		}},
		{name: "the default user reads the configuration of the server", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.ConfigGet(ctx, "maxmemory").Err()
		}},
		{name: "the default user clears the server", refused: true, run: func(ctx context.Context, c *redis.Client) error {
			return c.FlushAll(ctx).Err()
		}},
	}
	for _, tt := range commands {
		t.Run(tt.name, func(t *testing.T) {
			runAsUser(ctx, t, stand, tt)
		})
	}
}

// checkServerLimits wants the limits as the server read them, not as
// redis.conf writes them.
func checkServerLimits(ctx context.Context, t *testing.T, admin *redis.Client) {
	t.Helper()
	limits := []struct {
		setting string
		want    string
	}{
		{setting: "maxclients", want: "32"},
		{setting: "maxmemory", want: "67108864"},
		{setting: "maxmemory-policy", want: "noeviction"},
		{setting: "save", want: ""},
		{setting: "appendonly", want: "no"},
	}
	for _, tt := range limits {
		t.Run("the server runs with "+tt.setting, func(t *testing.T) {
			values, err := admin.ConfigGet(ctx, tt.setting).Result()
			if err != nil {
				t.Fatalf("CONFIG GET %s as %s: %v", tt.setting, redisAdminUser, err)
			}
			if values[tt.setting] != tt.want {
				t.Errorf("%s = %q, want %q", tt.setting, values[tt.setting], tt.want)
			}
		})
	}
	t.Run("the server bounds the answers it holds for a client", func(t *testing.T) {
		const want = "normal 16777216 8388608 30"
		values, err := admin.ConfigGet(ctx, "client-output-buffer-limit").Result()
		if err != nil {
			t.Fatalf("CONFIG GET client-output-buffer-limit as %s: %v", redisAdminUser, err)
		}
		if limit := values["client-output-buffer-limit"]; !strings.HasPrefix(limit, want) {
			t.Errorf("client-output-buffer-limit = %q, want it to begin with %q", limit, want)
		}
	})
}

// userCommand is a command a stand user runs, and whether the server must
// refuse it.
type userCommand struct {
	name string
	user string // "" is the default user, which has no password
	run  func(context.Context, *redis.Client) error
	// refused says that the server answers the user NOPERM.
	refused bool
}

// runAsUser runs tt's command over a new connection of tt's user.
func runAsUser(ctx context.Context, t *testing.T, stand *Stand, tt userCommand) {
	t.Helper()
	// admin writes the fixture's keys: a user that may not read a key has
	// to be refused on the key, not told the key is missing.
	stand.FlushRedis(ctx, t)
	if err := stand.redis.admin.MSet(ctx, "catalog:event:1", "{}", "catalog:event:2", "{}", "other:1", "{}").Err(); err != nil {
		t.Fatalf("write the keys of the fixture as %s: %v", redisAdminUser, err)
	}

	password := ""
	if tt.user != "" {
		password = stand.RedisPassword(t, tt.user)
	}
	client := newRedisClient(stand.RedisAddr(t), tt.user, password, 1)
	defer func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	}()

	err := client.Ping(ctx).Err()
	if err != nil {
		t.Fatalf("the user cannot open a connection at all: %v", err)
	}
	switch err = tt.run(ctx, client); {
	case tt.refused && !isNoPerm(err):
		t.Errorf("the server answered %v, want NOPERM", err)
	case !tt.refused && err != nil:
		t.Errorf("the server answered %v, want the command to run", err)
	}
}

// isNoPerm tells whether the server refused the command because the user
// has no permission for it, or for a key of it.
func isNoPerm(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOPERM")
}
