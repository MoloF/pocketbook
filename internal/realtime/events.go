package realtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	betv1 "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/kafkax"
	"github.com/MoloF/pocketbook/pkg/obs"
)

// eventsGroupPrefix starts the name of the consumer group of the personal
// events of an instance, made up at every start like the one of the line.
const eventsGroupPrefix = "realtime-events-"

// The events of bet.events and wallet.events the service shows a player,
// by the full names the header event-type carries.
var (
	betAcceptedType          = fullName(&betv1.BetAccepted{})
	betSettlementAppliedType = fullName(&betv1.BetSettlementApplied{})
	betVoidedType            = fullName(&betv1.BetVoided{})
	balanceChangedType       = fullName(&walletv1.BalanceChanged{})
)

func fullName(m proto.Message) string {
	return string(m.ProtoReflect().Descriptor().FullName())
}

// eventReader reads bet.events and wallet.events and hands each event to
// the connections of its player and its brand.
//
// A personal event is a hint to read the state again through BFF, not a
// record to keep (MEC-REALTIME): an instance reads the two topics from where
// they ended when it started, with a group of its own that commits nothing.
// A player who is not connected to the instance at the moment misses the
// event, and nothing waits for one.
//
// Where they ended is taken by offset, not by time: every message written
// after the ends were taken is read, however long the group takes to join
// and whatever clock its producer has. A group that lost its membership goes
// on where it stopped, so a player misses nothing written while it was out.
type eventReader struct {
	brokers  []string
	bets     string
	wallet   string
	hub      *hub
	logger   *slog.Logger
	watchdog *obs.Watchdog
	skipped  *prometheus.CounterVec
	// leaveWithin is the time the reader has to leave its group at the stop.
	leaveWithin time.Duration

	// ready is closed once the ends are taken.
	ready chan struct{}
	// tookEnds, when set, is called once the ends are taken and before any
	// partition starts from them: a test writes a message into that moment.
	tookEnds func()
	// options are added to those of the client: a test cuts the reader off
	// Kafka with them.
	options []kgo.Opt
}

func newEventReader(brokers []string, bets, wallet string, h *hub, logger *slog.Logger, watchdog *obs.Watchdog, skipped *prometheus.CounterVec, leaveWithin time.Duration) *eventReader {
	return &eventReader{
		brokers: brokers, bets: bets, wallet: wallet, hub: h, logger: logger, watchdog: watchdog, skipped: skipped,
		leaveWithin: leaveWithin, ready: make(chan struct{}),
	}
}

// isReady tells whether the reader knows where every partition starts.
func (r *eventReader) isReady() bool {
	select {
	case <-r.ready:
		return true
	default:
		return false
	}
}

// run reads until ctx is cancelled.
func (r *eventReader) run(ctx context.Context) {
	reader, err := kafkax.NewReader(kafkax.ReaderConfig{
		Brokers:      r.brokers,
		Topics:       []string{r.bets, r.wallet},
		GroupPrefix:  eventsGroupPrefix,
		From:         kafkax.FromEnds,
		LeaveTimeout: r.leaveWithin,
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
func (r *eventReader) read(record *kgo.Record) {
	eventType := kafkax.Header(record, kafkax.HeaderEventType)
	var event interface {
		proto.Message
		GetEnvelope() *commonv1.Envelope
		GetPlayerId() string
	}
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
	to := playerKey{player: event.GetPlayerId(), brand: event.GetEnvelope().GetBrandId()}
	if to.player == "" || to.brand == "" {
		r.skip(record, reasonInvalid, errors.New("the event names no player or no brand"))
		return
	}
	data, err := eventData(event)
	if err != nil {
		r.skip(record, reasonInvalid, err)
		return
	}
	r.hub.deliver(to, eventFrame(data))
}

// eventData is what the player is shown of the event. An error says what is
// missing, and never quotes an amount.
func eventData(event proto.Message) (any, error) {
	bet := func(id, status string) (any, error) {
		if id == "" {
			return nil, errors.New("the event names no bet")
		}
		return betEvent{Kind: "bet", BetID: id, Status: status}, nil
	}
	switch e := event.(type) {
	case *betv1.BetAccepted:
		return bet(e.GetBetId(), "accepted")
	case *betv1.BetSettlementApplied:
		return bet(e.GetBetId(), "settled")
	case *betv1.BetVoided:
		return bet(e.GetBetId(), "voided")
	case *walletv1.BalanceChanged:
		if e.GetCurrency() == "" || e.GetEnvelope().GetEntityVersion() < 1 {
			return nil, errors.New("the balance has no currency or no version")
		}
		return balanceEvent{
			Kind: "balance", Currency: e.GetCurrency(), Available: e.GetAvailable(), Held: e.GetHeld(),
			Version: e.GetEnvelope().GetEntityVersion(),
		}, nil
	}
	return nil, fmt.Errorf("no personal event: %T", event)
}

func (r *eventReader) skip(record *kgo.Record, reason string, err error) {
	skipMessage(r.skipped, r.logger, record, reason, err)
}
