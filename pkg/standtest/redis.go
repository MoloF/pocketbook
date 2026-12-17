package standtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// RedisImage is the stand's Redis image; a test fails when compose.yaml
// names another.
const RedisImage = "redis:8.12.2"

// The stand's Redis files and the paths compose.yaml mounts them at. The
// users file is a template: start.sh renders it with the environment's
// passwords into redisACLFilePath, redis.conf's aclfile.
const (
	redisConfig        = "deploy/compose/redis/redis.conf"
	redisUsers         = "deploy/compose/redis/users.acl"
	redisStart         = "deploy/compose/redis/start.sh"
	redisConfigPath    = "/etc/redis/redis.conf"
	redisUsersPath     = "/opt/pocketbook/users.acl"
	redisStartPath     = "/opt/pocketbook/start.sh"
	redisACLFilePath   = "/run/redis/users.acl"
	redisPort          = "6379/tcp"
	redisStartDeadline = 30 * time.Second
)

// redisAdminUser is the one stand user that reads the server's
// configuration and clears its keys; the tests and CI's stand job connect
// as it.
const redisAdminUser = "admin"

// redisStand is one test package's Redis: the stand's server, files and
// users, with passwords made up for this container.
type redisStand struct {
	container *testcontainers.DockerContainer
	address   string            // host:port as the test reaches it
	passwords map[string]string // by users.acl user
	admin     *redis.Client
}

// startRedis starts Redis as compose.yaml does: start.sh renders the users
// file from the environment, and the repository's redis.conf and users.acl
// are mounted where compose.yaml mounts them. Each user with a password gets
// one made up here.
func startRedis(repoRoot string) (s *redisStand, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	template, err := os.ReadFile(filepath.Join(repoRoot, redisUsers))
	if err != nil {
		return nil, err
	}
	users, err := parseACL(string(template))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", redisUsers, err)
	}

	s = &redisStand{passwords: map[string]string{}}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.terminate())
			s = nil
		}
	}()

	environment := map[string]string{}
	for _, user := range users {
		// The default user pings without a password and has no variable.
		if user.Password == "" {
			continue
		}
		// A secret, not an identifier: random text, not a UUID v7.
		password := rand.Text()
		s.passwords[user.Name] = password
		environment[user.Password] = password
	}

	s.container, err = testcontainers.Run(ctx, RedisImage,
		testcontainers.WithEntrypoint("sh", redisStartPath),
		testcontainers.WithEnv(environment),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				HostFilePath:      filepath.Join(repoRoot, redisConfig),
				ContainerFilePath: redisConfigPath,
				FileMode:          0o644,
			},
			testcontainers.ContainerFile{
				HostFilePath:      filepath.Join(repoRoot, redisUsers),
				ContainerFilePath: redisUsersPath,
				FileMode:          0o644,
			},
			testcontainers.ContainerFile{
				HostFilePath:      filepath.Join(repoRoot, redisStart),
				ContainerFilePath: redisStartPath,
				FileMode:          0o644,
			},
		),
		testcontainers.WithExposedPorts(redisPort),
		// The line the server writes once it serves clients, and the port as
		// the test reaches it, which Docker may forward a moment later. A
		// users file the server cannot read stops it before the line, and
		// the wait runs out.
		testcontainers.WithWaitStrategyAndDeadline(redisStartDeadline,
			wait.ForLog("Ready to accept connections tcp"), wait.ForListeningPort(redisPort)),
	)
	if err != nil {
		return s, err
	}

	host, err := s.container.Host(ctx)
	if err != nil {
		return s, fmt.Errorf("host of the container: %w", err)
	}
	port, err := mappedPort(ctx, s.container, redisPort)
	if err != nil {
		return s, fmt.Errorf("port of the container: %w", err)
	}
	s.address = net.JoinHostPort(host, port)

	s.admin = newRedisClient(s.address, redisAdminUser, s.passwords[redisAdminUser], 1)
	if err := s.admin.Ping(ctx).Err(); err != nil {
		return s, fmt.Errorf("ask the server as %s: %w", redisAdminUser, err)
	}
	return s, nil
}

// newRedisClient builds a client as the services do: the user and password
// travel in the handshake's HELLO, and neither CLIENT SETINFO nor Redis
// Cloud's maintenance notifications are sent, which no stand user may do.
// Pipelines run on the client's pool, as in the services: otherwise go-redis
// keeps a second pool for them, ten connections outside PoolSize.
func newRedisClient(address, user, password string, poolSize int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:                     address,
		Username:                 user,
		Password:                 password,
		PoolSize:                 poolSize,
		PipelinePoolSize:         -1,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
}

func (s *redisStand) terminate() error {
	var err error
	if s.admin != nil {
		if closeErr := s.admin.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close the Redis client of the stand: %w", closeErr))
		}
	}
	if terminateErr := testcontainers.TerminateContainer(s.container); terminateErr != nil {
		err = errors.Join(err, fmt.Errorf("remove the Redis container: %w", terminateErr))
	}
	return err
}

// RedisAddr returns the package Redis's host:port, as REDIS_PORT publishes
// it on the stand.
func (s *Stand) RedisAddr(t testing.TB) string {
	t.Helper()
	if s.redis == nil {
		t.Fatal("standtest: the package did not ask for Redis")
	}
	return s.redis.address
}

// RedisPassword returns a users.acl user's password: line, line_load, bff or
// admin. It is made up for the package's container and gone with it.
func (s *Stand) RedisPassword(t testing.TB, user string) string {
	t.Helper()
	if s.redis == nil {
		t.Fatal("standtest: the package did not ask for Redis")
	}
	password, found := s.redis.passwords[user]
	if !found {
		t.Fatalf("standtest: %s declares no user %s with a password", redisUsers, user)
	}
	return password
}

// FlushRedis clears every key as the admin user. A test calls it between
// tests: the package shares the server, and no service user may clear it.
func (s *Stand) FlushRedis(ctx context.Context, t testing.TB) {
	t.Helper()
	if s.redis == nil {
		t.Fatal("standtest: the package did not ask for Redis")
	}
	if err := s.redis.admin.FlushAll(ctx).Err(); err != nil {
		t.Fatalf("clear the Redis of the package: %v", err)
	}
}

// aclUser is one user of the users.acl template, which names each password
// by its variable.
type aclUser struct {
	Name string
	// Password is the variable start.sh reads the password from, empty for
	// a user that logs in without one.
	Password string
	// Rules follow the name, as the file writes them.
	Rules []string
}

// parseACL reads users.acl's users. Every line but a comment or a blank one
// declares a user: start.sh renders exactly those.
func parseACL(text string) ([]aclUser, error) {
	var users []aclUser
	for number, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[0] != "user" {
			return nil, fmt.Errorf("line %d: %q, want a line `user <name> <rules>`", number+1, line)
		}
		user := aclUser{Name: fields[1], Rules: fields[2:]}
		for _, rule := range user.Rules {
			variable, isPlaceholder := passwordVariable(rule)
			if !isPlaceholder {
				continue
			}
			if user.Password != "" {
				return nil, fmt.Errorf("line %d: user %s has more than one password", number+1, user.Name)
			}
			user.Password = variable
		}
		users = append(users, user)
	}
	if len(users) == 0 {
		return nil, errors.New("the file declares no user")
	}
	return users, nil
}

// passwordVariable reads the placeholder start.sh renders: >@NAME@ is the
// password in variable NAME. A rule that sets a password another way, such
// as a written-out password or its hash, is no placeholder, and a test fails
// on it.
func passwordVariable(rule string) (string, bool) {
	variable, hasPrefix := strings.CutPrefix(rule, ">@")
	if !hasPrefix {
		return "", false
	}
	return strings.TrimSuffix(variable, "@"), strings.HasSuffix(variable, "@")
}

// setsPassword tells whether a rule touches the user's passwords at all: a
// written-out password (>), its hash (#) or one taken away (< and !).
func setsPassword(rule string) bool {
	return strings.HasPrefix(rule, ">") || strings.HasPrefix(rule, "#") ||
		strings.HasPrefix(rule, "<") || strings.HasPrefix(rule, "!")
}

// everyKey tells whether the user may touch every key; `allkeys` is the
// older word for ~*.
func (u aclUser) everyKey() bool {
	return u.hasRule("allkeys", "~*", "%RW~*")
}

// keyPatterns returns the key patterns the user may touch: ~pattern, and
// %R~, %W~ or %RW~ for one it may only read or only write.
func (u aclUser) keyPatterns() []string {
	var patterns []string
	for _, rule := range u.Rules {
		if strings.HasPrefix(rule, "~") || strings.HasPrefix(rule, "%") {
			patterns = append(patterns, rule)
		}
	}
	return patterns
}

// everyChannel tells whether the user may use every pub/sub channel.
func (u aclUser) everyChannel() bool {
	return u.hasRule("allchannels", "&*")
}

// channelPatterns returns the channel patterns the user may use.
func (u aclUser) channelPatterns() []string {
	var patterns []string
	for _, rule := range u.Rules {
		if strings.HasPrefix(rule, "&") {
			patterns = append(patterns, rule)
		}
	}
	return patterns
}

// everyCommand tells whether the user may run every command.
func (u aclUser) everyCommand() bool {
	return u.hasRule("allcommands", "+@all")
}

// commands returns the user's command rules in file order, which is their
// meaning: a later rule takes back what an earlier one gave.
func (u aclUser) commands() []string {
	var commands []string
	for _, rule := range u.Rules {
		if strings.HasPrefix(rule, "+") || strings.HasPrefix(rule, "-") {
			commands = append(commands, rule)
		}
	}
	return commands
}

// rights returns the user's rules but its password placeholder, in file
// order.
func (u aclUser) rights() []string {
	rights := make([]string, 0, len(u.Rules))
	for _, rule := range u.Rules {
		if _, isPlaceholder := passwordVariable(rule); !isPlaceholder {
			rights = append(rights, rule)
		}
	}
	return rights
}

func (u aclUser) hasRule(rules ...string) bool {
	for _, rule := range u.Rules {
		for _, want := range rules {
			if rule == want {
				return true
			}
		}
	}
	return false
}
