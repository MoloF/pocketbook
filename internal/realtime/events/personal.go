package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/realtime/hub"
	"github.com/MoloF/pocketbook/internal/realtime/personal"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// personalGroupPrefix starts the name of an instance's group for personal
// events, made up at every start like the line's.
const personalGroupPrefix = "realtime-events-"

// The events of bet.events and wallet.events a player is shown, by the full
// names their event-type header carries.
var (
	betAcceptedType          = fullName(&betv1.BetAccepted{})
	betSettlementAppliedType = fullName(&betv1.BetSettlementApplied{})
	betVoidedType            = fullName(&betv1.BetVoided{})
	balanceChangedType       = fullName(&walletv1.BalanceChanged{})
)

func fullName(m proto.Message) string {
	return string(m.ProtoReflect().Descriptor().FullName())
}

// PersonalReader reads bet.events and wallet.events and hands each event to
// the connections of its player and brand.
//
// An instance reads the two topics from where they ended when it started,
// in a group of its own that commits nothing: a player who is not connected
// to the instance at the moment misses the event, and nothing waits for one.
//
// Where they ended is taken by offset, not by time: every message written
// after the ends were taken is read, however long the group takes to join
// and whatever clock its producer has. A group that lost its membership goes
// on where it stopped, so a player misses nothing written while it was out.
type PersonalReader struct {
	cfg      Config
	hub      *hub.Hub
	skipped  *prometheus.CounterVec
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// ready is closed once the ends are taken.
	ready chan struct{}
	// tookEnds, when set, is called once the ends are taken and before any
	// partition starts from them: a test writes a message into that moment.
	tookEnds func()
	// options are added to the client's: a test cuts the reader off Kafka
	// with them.
	options []kgo.Opt
}

// NewPersonalReader returns the personal events' reader into the hub.
func NewPersonalReader(cfg Config, h *hub.Hub, skipped *prometheus.CounterVec, logger *slog.Logger, watchdog *obs.Watchdog) *PersonalReader {
	return &PersonalReader{cfg: cfg, hub: h, skipped: skipped, logger: logger, watchdog: watchdog, ready: make(chan struct{})}
}

// IsReady tells whether the reader knows where every partition starts.
func (r *PersonalReader) IsReady() bool {
	select {
	case <-r.ready:
		return true
	default:
		return false
	}
}

// Run reads until ctx is cancelled.
func (r *PersonalReader) Run(ctx context.Context) {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.cfg.Brokers,
		SASL:         r.cfg.SASL,
		Topics:       []string{r.cfg.BetTopic, r.cfg.WalletTopic},
		GroupPrefix:  personalGroupPrefix,
		From:         kafkax.FromEnds,
		LeaveTimeout: r.cfg.LeaveWithin,
		Options:      r.options,
	}, r.logger)
	if err != nil {
		r.logger.Error("the reader of the personal events did not start: the players get none", "error", err.Error())
		return
	}
	defer reader.Close()
	if _, err := reader.Ends(ctx); err != nil {
		return
	}
	if r.tookEnds != nil {
		r.tookEnds()
	}
	close(r.ready)
	reader.Run(ctx, func(fetches kgo.Fetches) {
		end := r.watchdog.Begin(watchdogEvents, eventsTurnTimeout)
		defer end()
		fetches.EachRecord(r.read)
	})
}

// read hands one event to its player, or passes it by.
func (r *PersonalReader) read(record *kgo.Record) {
	eventType := kafkax.Header(record, kafkax.HeaderEventType)
	var event proto.Message
	switch eventType {
	case betAcceptedType:
		event = &betv1.BetAccepted{}
	case betSettlementAppliedType:
		event = &betv1.BetSettlementApplied{}
	case betVoidedType:
		event = &betv1.BetVoided{}
	case balanceChangedType:
		event = &walletv1.BalanceChanged{}
	case "":
		r.skip(record, reasonNoEventType, errors.New("the message has no "+kafkax.HeaderEventType+" header"))
		return
	default:
		// An event a player is not shown.
		return
	}
	if err := proto.Unmarshal(record.Value, event); err != nil {
		r.skip(record, reasonUndecodable, fmt.Errorf("decode %s: %w", eventType, err))
		return
	}
	to, shown, err := personal.Read(event)
	if err != nil {
		r.skip(record, reasonInvalid, err)
		return
	}
	r.hub.Deliver(to, shown)
}

func (r *PersonalReader) skip(record *kgo.Record, reason string, err error) {
	skipMessage(r.skipped, r.logger, record, reason, err)
}
