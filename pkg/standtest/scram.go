package standtest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// SCRAMKafka is a broker of the stand's image that lets a client in only
// when it signs in by SCRAM-SHA-512, as the broker of the kind stand does.
// It has one user. The tests of the clients' accounts run against it.
type SCRAMKafka struct {
	// Brokers is the address of its listener for the clients.
	Brokers []string
	// Username and Password are its one user's.
	Username string
	Password string
}

// The user of a test broker, never of a stand.
const (
	scramUsername = "tester"
	scramPassword = "tester-secret"
)

// scramInternalPort is the broker's listener without SASL. It is not
// published: the broker replicates through it, and the user is made through
// it from inside the container.
const scramInternalPort = "19092"

// scramSignInPoll is how often StartSCRAMKafka tries to sign in while the
// broker learns of its new user.
const scramSignInPoll = 100 * time.Millisecond

// scramEnvironment is the stand broker's environment with the listener for
// the clients behind SCRAM-SHA-512. The image turns a variable into a
// setting by its name: "_" becomes ".", "__" "_" and "___" "-".
func scramEnvironment(port string) map[string]string {
	env := kafkaEnvironment(port)
	maps.Copy(env, map[string]string{
		"KAFKA_LISTENERS":                                              "SCRAM://:" + port + ",INTERNAL://:" + scramInternalPort + ",CONTROLLER://:9093",
		"KAFKA_ADVERTISED_LISTENERS":                                   "SCRAM://localhost:" + port + ",INTERNAL://localhost:" + scramInternalPort,
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":                         "SCRAM:SASL_PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
		"KAFKA_INTER_BROKER_LISTENER_NAME":                             "INTERNAL",
		"KAFKA_SASL_ENABLED_MECHANISMS":                                "SCRAM-SHA-512",
		"KAFKA_LISTENER_NAME_SCRAM_SCRAM___SHA___512_SASL_JAAS_CONFIG": "org.apache.kafka.common.security.scram.ScramLoginModule required;",
	})
	return env
}

// StartSCRAMKafka starts the broker for the test and removes it when the
// test ends. It returns once the user can sign in.
func StartSCRAMKafka(t testing.TB) *SCRAMKafka {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	var (
		k   *SCRAMKafka
		err error
	)
	for range kafkaStartAttempts {
		if k, err = startSCRAMKafkaOnce(ctx, t); err == nil || !portIsTaken(err) {
			break
		}
	}
	if err != nil {
		t.Fatalf("start a Kafka with SCRAM: %v", err)
	}
	return k
}

func startSCRAMKafkaOnce(ctx context.Context, t testing.TB) (*SCRAMKafka, error) {
	port, err := freePort(ctx)
	if err != nil {
		return nil, fmt.Errorf("choose a port: %w", err)
	}
	broker, err := testcontainers.Run(ctx, KafkaImage,
		testcontainers.WithEnv(scramEnvironment(port)),
		testcontainers.WithExposedPorts(port+"/tcp"),
		publishedOnLoopback(port),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
	)
	if err != nil {
		return nil, errors.Join(err, testcontainers.TerminateContainer(broker))
	}
	testcontainers.CleanupContainer(t, broker)

	k := &SCRAMKafka{
		Brokers:  []string{net.JoinHostPort("localhost", port)},
		Username: scramUsername,
		Password: scramPassword,
	}
	if err := addSCRAMUser(ctx, broker, k.Username, k.Password); err != nil {
		return nil, err
	}
	if err := k.waitForSignIn(ctx); err != nil {
		return nil, err
	}
	return k, nil
}

// addSCRAMUser makes the user with the tools of the image, through the
// listener without SASL.
func addSCRAMUser(ctx context.Context, broker *testcontainers.DockerContainer, username, password string) error {
	code, output, err := broker.Exec(ctx, []string{
		"/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "localhost:" + scramInternalPort,
		"--alter", "--entity-type", "users", "--entity-name", username,
		"--add-config", "SCRAM-SHA-512=[password=" + password + "]",
	}, tcexec.Multiplexed())
	if err != nil {
		return fmt.Errorf("make the SCRAM user: %w", err)
	}
	if code != 0 {
		text, _ := io.ReadAll(output)
		return fmt.Errorf("make the SCRAM user: kafka-configs.sh exited with %d: %s", code, text)
	}
	return nil
}

// waitForSignIn tries to sign in until the broker knows the user: the user
// reaches the listener a moment after the tool returns.
func (k *SCRAMKafka) waitForSignIn(ctx context.Context) error {
	client, err := kgo.NewClient(k.ClientOptions()...)
	if err != nil {
		return err
	}
	defer client.Close()
	for {
		err := client.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-time.After(scramSignInPoll):
		case <-ctx.Done():
			return fmt.Errorf("sign in as %s: %w", k.Username, err)
		}
	}
}

// ClientOptions are the options of a client that reaches the broker as
// its user.
func (k *SCRAMKafka) ClientOptions() []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(k.Brokers...),
		kgo.SASL(scram.Auth{User: k.Username, Pass: k.Password}.AsSha512Mechanism()),
	}
}

// NewTopic creates a topic of the given name and partitions and returns
// once every partition has a leader.
func (k *SCRAMKafka) NewTopic(ctx context.Context, t testing.TB, name string, partitions int32) {
	t.Helper()
	client, err := kgo.NewClient(k.ClientOptions()...)
	if err != nil {
		t.Fatalf("create the topic %s: %v", name, err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, partitions, 1, nil, name); err != nil {
		t.Fatalf("create the topic %s: %v", name, err)
	}
	waitForLeaders(ctx, t, admin, name, partitions)
}
