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

// RedisImage is the image of the stand. A test of this package fails when
// compose.yaml names another one.
const RedisImage = "redis:8.12.2"

// The files of the Redis of the stand, from the root of the repository, and
// the paths compose.yaml mounts them at. The file of users is a template:
// start.sh renders it, with the passwords of the environment, into
// redisACLFilePath, which is the aclfile of redis.conf.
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

// redisAdminUser is the user the tests and the job stand of CI connect as:
// the one user of the stand that reads the configuration of the server and
// clears its keys.
const redisAdminUser = "admin"

// redisStand is the Redis of one test package: the server of the stand with
// the files and the users of the stand, and passwords that exist for this
// one container.
type redisStand struct {
	container *testcontainers.DockerContainer
	address   string            // host:port as seen from the test
	passwords map[string]string // user of users.acl -> its password
	admin     *redis.Client
}

// startRedis starts Redis the way compose.yaml starts it: with start.sh,
// which renders the file of users from the environment, and redis.conf and
// users.acl of the repository where compose.yaml mounts them. Every user
// that has a password gets one that is made up here.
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
		// the test reaches it: Docker may forward it a moment later. A file
		// of users the server cannot read stops it before the line, and the
		// wait runs out.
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

// newRedisClient builds a client the way a service of the project builds
// one: the user and its password travel in the HELLO of the handshake, and
// neither CLIENT SETINFO nor the maintenance notifications of Redis Cloud
// are sent, which no user of the stand has the permission for. A pipeline
// runs on its pool, as in the services: go-redis would otherwise keep a
// second pool for pipelines, ten connections outside the pool.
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

// RedisAddr returns the address of the Redis of the package: host:port, as
// REDIS_PORT publishes it on the stand.
func (s *Stand) RedisAddr(t testing.TB) string {
	t.Helper()
	if s.redis == nil {
		t.Fatal("standtest: the package did not ask for Redis")
	}
	return s.redis.address
}

// RedisPassword returns the password of a user of users.acl: line,
// line_load, bff or admin. The password is made up for the container of the
// package and is gone with it.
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

// FlushRedis clears every key of the server under the user admin: what a
// test does between tests, because the server is shared by the whole
// package and no service may clear it.
func (s *Stand) FlushRedis(ctx context.Context, t testing.TB) {
	t.Helper()
	if s.redis == nil {
		t.Fatal("standtest: the package did not ask for Redis")
	}
	if err := s.redis.admin.FlushAll(ctx).Err(); err != nil {
		t.Fatalf("clear the Redis of the package: %v", err)
	}
}

// aclUser is one user of users.acl, the template of the repository where
// the password of a user is written as the name of a variable.
type aclUser struct {
	// Name is the user as Redis knows it.
	Name string
	// Password is the variable start.sh takes the password from, empty for
	// a user that logs in without one.
	Password string
	// Rules are the words that follow the name, as the file writes them.
	Rules []string
}

// parseACL reads users.acl into its users. Every line but a comment and an
// empty one declares a user: those are the lines start.sh renders.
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
// password in the variable NAME. A rule that sets a password another way,
// such as a password written out or a hash of one, is no placeholder, and a
// test of this package fails on it.
func passwordVariable(rule string) (string, bool) {
	variable, hasPrefix := strings.CutPrefix(rule, ">@")
	if !hasPrefix {
		return "", false
	}
	return strings.TrimSuffix(variable, "@"), strings.HasSuffix(variable, "@")
}

// setsPassword tells whether a rule gives the user a password at all: a
// password written out (>), a hash of one (#) or one taken away (< and !).
func setsPassword(rule string) bool {
	return strings.HasPrefix(rule, ">") || strings.HasPrefix(rule, "#") ||
		strings.HasPrefix(rule, "<") || strings.HasPrefix(rule, "!")
}

// everyKey tells whether the user may touch every key of the server.
// `allkeys` is the older word for the pattern ~*.
func (u aclUser) everyKey() bool {
	return u.hasRule("allkeys", "~*", "%RW~*")
}

// keyPatterns returns the patterns of keys the user may touch: ~pattern,
// and %R~, %W~ or %RW~ for a pattern it may only read or only write.
func (u aclUser) keyPatterns() []string {
	var patterns []string
	for _, rule := range u.Rules {
		if strings.HasPrefix(rule, "~") || strings.HasPrefix(rule, "%") {
			patterns = append(patterns, rule)
		}
	}
	return patterns
}

// everyChannel tells whether the user may use every channel of pub/sub.
func (u aclUser) everyChannel() bool {
	return u.hasRule("allchannels", "&*")
}

// channelPatterns returns the patterns of channels the user may use.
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

// commands returns the rules that say which commands the user has, in the
// order the file writes them: the order is what they mean, because a later
// rule takes back what an earlier one gave.
func (u aclUser) commands() []string {
	var commands []string
	for _, rule := range u.Rules {
		if strings.HasPrefix(rule, "+") || strings.HasPrefix(rule, "-") {
			commands = append(commands, rule)
		}
	}
	return commands
}

// rights returns the rules of the user but the one that gives it its
// password, in the order the file writes them.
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
