package standtest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaImage is the stand's Kafka image; a test fails when compose.yaml
// names another.
const KafkaImage = "apache/kafka:4.4.0"

// kafkaStartAttempts bounds the starts when the port chosen for the broker
// turns out to be taken.
const kafkaStartAttempts = 3

// topicPollInterval is how often createTopic asks whether a new topic is
// ready.
const topicPollInterval = 10 * time.Millisecond

// kafkaEnvironment is the stand broker's environment: the kafka service's
// variables in compose.yaml, with port in place of ${KAFKA_PORT:?}. A test
// fails when the two differ.
//
// The broker listens inside the container on the port published on the
// host: after the first connection clients go to the advertised address,
// which has to work from the test.
func kafkaEnvironment(port string) map[string]string {
	return map[string]string{
		"KAFKA_NODE_ID":                                  "1",
		"KAFKA_PROCESS_ROLES":                            "broker,controller",
		"KAFKA_LISTENERS":                                "PLAINTEXT://:" + port + ",CONTROLLER://:9093",
		"KAFKA_ADVERTISED_LISTENERS":                     "PLAINTEXT://localhost:" + port,
		"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
		"KAFKA_INTER_BROKER_LISTENER_NAME":               "PLAINTEXT",
		"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
		"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
		"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
		"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
		"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
		"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
		"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
		"KAFKA_LOG_RETENTION_MS":                         "21600000",
		"KAFKA_LOG_ROLL_MS":                              "3600000",
	}
}

// kafkaStand is one test package's Kafka broker.
type kafkaStand struct {
	container *testcontainers.DockerContainer
	address   string // advertised

	topics atomic.Int64 // counts the topics handed out, to name them
}

// startKafka starts the stand's broker as a plain container. The
// testcontainers Kafka module cannot: it runs the Confluent image's scripts,
// which the stand's apache/kafka image lacks.
func startKafka() (*kafkaStand, error) {
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()

	var err error
	for range kafkaStartAttempts {
		var stand *kafkaStand
		stand, err = startKafkaOnce(ctx)
		if err == nil {
			return stand, nil
		}
		if !portIsTaken(err) {
			break
		}
	}
	return nil, err
}

// startKafkaOnce chooses a port, starts the broker on it and waits until
// the broker answers a client.
func startKafkaOnce(ctx context.Context) (*kafkaStand, error) {
	port, err := freePort(ctx)
	if err != nil {
		return nil, fmt.Errorf("choose a port: %w", err)
	}

	s := &kafkaStand{address: net.JoinHostPort("localhost", port)}
	s.container, err = testcontainers.Run(ctx, KafkaImage,
		testcontainers.WithEnv(kafkaEnvironment(port)),
		testcontainers.WithExposedPorts(port+"/tcp"),
		publishedOnLoopback(port),
		testcontainers.WithWaitStrategy(wait.ForLog("Kafka Server started")),
	)
	if err != nil {
		// A container that was created and then failed to start is
		// removed here; Run returns it together with the error.
		return nil, errors.Join(err, testcontainers.TerminateContainer(s.container))
	}

	// The log line comes before the first client is served.
	client, err := kgo.NewClient(kgo.SeedBrokers(s.address))
	if err == nil {
		err = client.Ping(ctx)
		client.Close()
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("ask the broker: %w", err), testcontainers.TerminateContainer(s.container))
	}
	return s, nil
}

// publishedOnLoopback publishes the container's port as the stand does:
// the same port of the host, on 127.0.0.1 only.
func publishedOnLoopback(port string) testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(hostConfig *container.HostConfig) {
		hostConfig.PortBindings = network.PortMap{
			network.MustParsePort(port + "/tcp"): []network.PortBinding{{
				HostIP:   netip.MustParseAddr("127.0.0.1"),
				HostPort: port,
			}},
		}
	})
}

func (s *kafkaStand) terminate() error {
	if err := testcontainers.TerminateContainer(s.container); err != nil {
		return fmt.Errorf("remove the Kafka container: %w", err)
	}
	return nil
}

// freePort asks the system for a TCP port nobody listens on and gives it
// back at once. The broker learns its advertised address from its
// environment, so the port has to be known before it starts.
func freePort(ctx context.Context) (string, error) {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		return "", err
	}
	return strconv.Itoa(port), nil
}

// portIsTaken tells whether a container failed to start because another
// program took its port after freePort. Docker says so only in the error
// text.
func portIsTaken(err error) bool {
	text := err.Error()
	return strings.Contains(text, "port is already allocated") || strings.Contains(text, "address already in use")
}

// KafkaBrokers returns the broker's address, the seed a client takes.
func (s *Stand) KafkaBrokers(t testing.TB) []string {
	t.Helper()
	if s.kafka == nil {
		t.Fatal("standtest: the package did not ask for Kafka")
	}
	return []string{s.kafka.address}
}

// NewTopic creates a topic under a name unique in the package and returns
// the name.
func (s *Stand) NewTopic(ctx context.Context, t testing.TB, partitions int32) string {
	t.Helper()
	if s.kafka == nil {
		t.Fatal("standtest: the package did not ask for Kafka")
	}
	name := fmt.Sprintf("test-%d", s.kafka.topics.Add(1))
	s.CreateTopic(ctx, t, name, partitions)
	return name
}

// NewTopicWith is NewTopic with settings of the topic's own, such as
// "max.message.bytes", which hold from its first message. A setting changed
// on an existing topic holds only once the broker applies it, some time
// after it answers: on a busy machine a test writing straight after the
// change writes under the old setting.
func (s *Stand) NewTopicWith(ctx context.Context, t testing.TB, partitions int32, settings map[string]string) string {
	t.Helper()
	if s.kafka == nil {
		t.Fatal("standtest: the package did not ask for Kafka")
	}
	name := fmt.Sprintf("test-%d", s.kafka.topics.Add(1))
	s.createTopic(ctx, t, name, partitions, settings)
	return name
}

// CreateTopic creates a topic under the given name, such as the dead-letter
// topic next to a test's own. It returns once every partition has a leader.
func (s *Stand) CreateTopic(ctx context.Context, t testing.TB, name string, partitions int32) {
	t.Helper()
	s.createTopic(ctx, t, name, partitions, nil)
}

func (s *Stand) createTopic(ctx context.Context, t testing.TB, name string, partitions int32, settings map[string]string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(s.KafkaBrokers(t)...))
	if err != nil {
		t.Fatalf("create the topic %s: %v", name, err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	var configs map[string]*string
	if len(settings) > 0 {
		configs = make(map[string]*string, len(settings))
		for setting, value := range settings {
			configs[setting] = &value
		}
	}
	// One replica: the tests' stand is one broker.
	if _, err := admin.CreateTopic(ctx, partitions, 1, configs, name); err != nil {
		t.Fatalf("create the topic %s: %v", name, err)
	}
	waitForLeaders(ctx, t, admin, name, partitions)
}

// waitForLeaders returns once every partition of the new topic has a
// leader. A topic exists a moment before its partitions have leaders. A
// client that asks in that moment is told to come back and does not ask
// again for five seconds: one run in several, a test would stand still that
// long.
func waitForLeaders(ctx context.Context, t testing.TB, admin *kadm.Client, name string, partitions int32) {
	t.Helper()
	for {
		topics, err := admin.ListTopics(ctx, name)
		if err == nil && hasLeaders(topics[name], partitions) {
			return
		}
		select {
		case <-time.After(topicPollInterval):
		case <-ctx.Done():
			t.Fatalf("the topic %s has no leaders for its partitions: %v (last answer of the broker: %v)", name, ctx.Err(), err)
		}
	}
}

// readDeadline bounds ReadUntil: the records a test waits for come in
// milliseconds, and the deadline only stops a test that would hang.
const readDeadline = 60 * time.Second

// ReadUntil reads the topic from its start until done reports enough, and
// fails the test when readDeadline passes first.
func (s *Stand) ReadUntil(ctx context.Context, t testing.TB, topic string, done func([]*kgo.Record) bool) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(s.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		// A partition whose start is found after the others' is read only
		// once their fetch in flight returns, and the broker holds an empty
		// fetch this long, 5 s by default.
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, readDeadline)
	defer cancel()
	var (
		records []*kgo.Record
		// A broker error is retried until the deadline, then named in the
		// failure: it is usually why the records never came.
		fetchErr error
	)
	for !done(records) {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			if fetchErr != nil {
				t.Fatalf("read %s: %d records before the deadline, then: %v", topic, len(records), fetchErr)
			}
			t.Fatalf("%s: %d records read before the deadline, not what the test waits for", topic, len(records))
		}
		if err := fetches.Err(); err != nil {
			fetchErr = err
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

// hasLeaders tells whether the broker serves all the topic's partitions.
func hasLeaders(topic kadm.TopicDetail, partitions int32) bool {
	if topic.Err != nil || len(topic.Partitions) != int(partitions) {
		return false
	}
	for _, partition := range topic.Partitions {
		if partition.Err != nil || partition.Leader < 0 {
			return false
		}
	}
	return true
}
