package events

import (
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/line"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// The readers run against a Kafka of the package's own in a container, with
// topics of their own for every test.

const repoRoot = "../../.."

var theStand *standtest.Stand

func TestMain(m *testing.M) {
	os.Exit(standtest.Run(m, standtest.Config{RepoRoot: repoRoot, Kafka: true},
		func(stand *standtest.Stand) { theStand = stand }))
}

// discardLogger is a logger whose lines nobody reads.
var discardLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// testConfig is the readers' configuration against the package's Kafka, with
// topics of the test.
func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		Brokers:     theStand.KafkaBrokers(t),
		LineTopic:   theStand.NewTopic(t.Context(), t, 1),
		BetTopic:    theStand.NewTopic(t.Context(), t, 2),
		WalletTopic: theStand.NewTopic(t.Context(), t, 2),
		LeaveWithin: LeaveTimeout,
	}
}

// testHub is a hub over a copy of the line; ready says whether the copy is
// read back.
func testHub(ready bool) (*hub.Hub, *line.Line) {
	l := line.New(time.Now)
	if ready {
		l.StartFrom(map[int32]int64{})
	}
	return hub.New(l, hub.Limits{Connections: 10, Guests: 5, Topics: 10}), l
}

// connected is p's connection in the hub, with no network under it.
func connected(h *hub.Hub, p personal.Player) *hub.Client {
	c := hub.NewClient(p, 256, time.Now().Add(time.Hour), nil)
	h.Register(c)
	return c
}

// eventData returns the data of the messages waiting for the client and
// leaves the queue empty.
func eventData(t *testing.T, c *hub.Client) []json.RawMessage {
	t.Helper()
	var data []json.RawMessage
	for {
		frame, end := c.Next()
		if end != nil || frame == nil {
			return data
		}
		var m struct {
			Data json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(frame, &m); err != nil {
			t.Fatalf("a message that is no JSON: %s", frame)
		}
		data = append(data, m.Data)
	}
}

// holdHub holds the hub's lock until release is called, so a test can make a
// turn of the hub hang without reaching inside it. DropAll cuts every
// connection under the lock, and this connection's Close waits for release.
func holdHub(t *testing.T, h *hub.Hub) (release func()) {
	t.Helper()
	conn := &stuckConn{closing: make(chan struct{}), release: make(chan struct{})}
	holder := hub.NewClient(personal.Player{ID: "holder", Brand: "holder"}, 1, time.Now().Add(time.Hour), conn)
	h.Register(holder)
	dropped := make(chan struct{})
	go func() {
		defer close(dropped)
		h.DropAll()
	}()
	<-conn.closing
	var once sync.Once
	release = func() {
		once.Do(func() {
			close(conn.release)
			<-dropped
			h.Unregister(holder)
		})
	}
	t.Cleanup(release)
	return release
}

// stuckConn is a connection whose Close waits until it is released.
type stuckConn struct {
	net.Conn
	closing, release chan struct{}
}

func (c *stuckConn) Close() error {
	close(c.closing)
	<-c.release
	return nil
}
