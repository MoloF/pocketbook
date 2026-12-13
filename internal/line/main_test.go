package line

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// repoRoot is the root of the repository from the directory of this package.
const repoRoot = "../.."

// theStand is the Kafka and the Redis of the package: Redis of the image of
// the stand with its redis.conf and users.acl. It is set by TestMain.
var theStand *standtest.Stand

// TestMain fails the package if a test leaves a goroutine running: a service
// that has returned from Run must have stopped its consumer, its loops and
// its clients of Kafka and Redis.
func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{
		RepoRoot: repoRoot,
		Kafka:    true,
		Redis:    true,
	}, func(stand *standtest.Stand) { theStand = stand }))
}

// waitTimeout is how long a test waits for what the service does.
const waitTimeout = 30 * time.Second

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// newTopics makes the topics of the service for one test, with the
// dead-letter topics of the feed, and a consumer group of its own.
func newTopics(ctx context.Context, t *testing.T) topics {
	t.Helper()
	const partitions = 3
	made := topics{
		odds:    theStand.NewTopic(ctx, t, partitions),
		results: theStand.NewTopic(ctx, t, partitions),
		events:  theStand.NewTopicWith(ctx, t, partitions, map[string]string{"cleanup.policy": "compact"}),
		line:    theStand.NewTopicWith(ctx, t, partitions, map[string]string{"cleanup.policy": "compact"}),
	}
	made.group = "line-" + made.odds
	theStand.CreateTopic(ctx, t, made.odds+kafkax.DLQSuffix, partitions)
	theStand.CreateTopic(ctx, t, made.results+kafkax.DLQSuffix, partitions)
	theStand.CreateTopic(ctx, t, made.events+kafkax.DLQSuffix, partitions)
	return made
}

// testConfig is the configuration of the service in a test: the broker and
// the Redis of the package under the user of line-service, the topics of
// the test, and a pause before a closed market is forgotten as short as
// Validate lets it be. The feed is never judged silent unless a test says
// so.
func testConfig(t *testing.T, made topics) Config {
	t.Helper()
	cfg := Config{
		TracesEndpoint:      "http://" + closedAddr(t) + "/v1/traces",
		ShutdownTimeout:     10 * time.Second,
		KafkaBrokers:        theStand.KafkaBrokers(t),
		Margin:              "0.05",
		SuspendAfter:        time.Hour,
		RemoveAfter:         7 * time.Second,
		ForgetAfter:         2 * time.Hour,
		CatalogSyncInterval: 100 * time.Millisecond,
		NamesTTL:            time.Hour,
		RedisAddr:           theStand.RedisAddr(t),
		RedisUser:           "line",
		RedisPassword:       theStand.RedisPassword(t, "line"),
		RedisPoolSize:       4,
		RedisTimeout:        2 * time.Second,
		topics:              made,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// running is a line-service started by a test.
type running struct {
	addr    string
	client  *http.Client
	cancel  context.CancelFunc
	served  chan error
	stopped bool
}

// startService starts the service and waits until it has read the line
// back: until its /healthz answers 200. It is stopped when the test ends.
func startService(t *testing.T, cfg Config) *running {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	service := &running{
		addr:   listener.Addr().String(),
		client: &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second},
		cancel: cancel,
		served: make(chan error, 1),
	}
	go func() { service.served <- serve(ctx, cfg, listener) }()
	t.Cleanup(func() {
		if !service.stopped {
			service.stop(t)
		}
	})
	waitFor(t, "/healthz answers 200", func() bool { return service.healthz(t) == http.StatusOK })
	return service
}

// stop stops the service as a signal does and fails the test when it does
// not stop cleanly.
func (s *running) stop(t *testing.T) {
	t.Helper()
	s.stopped = true
	s.cancel()
	select {
	case err := <-s.served:
		if err != nil {
			t.Errorf("the service stopped with %v", err)
		}
	case <-time.After(waitTimeout):
		t.Fatalf("the service did not stop within %s", waitTimeout)
	}
}

func (s *running) get(t *testing.T, path string) (int, []byte) {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+s.addr+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := s.client.Do(request)
	if err != nil {
		return 0, nil
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, body
}

func (s *running) healthz(t *testing.T) int {
	t.Helper()
	status, _ := s.get(t, "/healthz")
	return status
}

// metric returns the value of a metric without labels on /metrics.
func (s *running) metric(t *testing.T, name string) (float64, bool) {
	t.Helper()
	_, body := s.get(t, "/metrics")
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		t.Fatalf("/metrics is not in the Prometheus text format: %v", err)
	}
	family := families[name]
	if family == nil || len(family.GetMetric()) == 0 {
		return 0, false
	}
	metric := family.GetMetric()[0]
	switch {
	case metric.GetGauge() != nil:
		return metric.GetGauge().GetValue(), true
	case metric.GetCounter() != nil:
		return metric.GetCounter().GetValue(), true
	}
	return 0, false
}

// waitFor asks until the answer is true, for waitTimeout at most.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s", waitTimeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// publish writes events of the feed to a topic, in the order given, as
// feed-simulator does: the key is the match.
func publish(ctx context.Context, t *testing.T, topic string, events ...interface {
	proto.Message
	GetEventId() string
}) {
	t.Helper()
	producer, err := kafkax.NewProducer(kafkax.ProducerConfig{Brokers: theStand.KafkaBrokers(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	messages := make([]kafkax.Message, 0, len(events))
	for _, event := range events {
		payload, err := proto.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		messages = append(messages, kafkax.Message{
			Topic: topic, Key: event.GetEventId(),
			EventType: string(event.ProtoReflect().Descriptor().FullName()), Payload: payload,
		})
	}
	if _, err := producer.Send(ctx, messages); err != nil {
		t.Fatalf("publish to %s: %v", topic, err)
	}
}

// recordsOf returns how many records the topic holds: the sum of the ends of
// its partitions, which start at zero in a topic of a test.
func recordsOf(ctx context.Context, t *testing.T, topic string) int64 {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(theStand.KafkaBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ends, err := kadm.NewClient(client).ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	ends.Each(func(end kadm.ListedOffset) { sum += end.Offset })
	return sum
}

// readTopic reads the topic from its start until it has want records.
func readTopic(ctx context.Context, t *testing.T, topic string, want int) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(theStand.KafkaBrokers(t)...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	readCtx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()
	var records []*kgo.Record
	for len(records) < want {
		fetches := client.PollFetches(readCtx)
		if readCtx.Err() != nil {
			t.Fatalf("%s has %d records after %s, want %d", topic, len(records), waitTimeout, want)
		}
		records = append(records, fetches.Records()...)
	}
	return records
}

// redisAs returns a client of the Redis of the package under an ACL user of
// the stand, closed when the test ends.
func redisAs(t *testing.T, user string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr:                     theStand.RedisAddr(t),
		Username:                 user,
		Password:                 theStand.RedisPassword(t, user),
		PoolSize:                 1,
		MaxRetries:               -1,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// closedAddr returns a local address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

// isNoPerm tells whether Redis refused a command for the ACL of the user.
func isNoPerm(err error) bool {
	var redisErr redis.Error
	return errors.As(err, &redisErr) && bytes.HasPrefix([]byte(redisErr.Error()), []byte("NOPERM"))
}
