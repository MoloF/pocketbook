package realtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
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
// Where they ended is taken by offset, not by time (DEC-100132): the reader
// asks Kafka for the ends of the partitions before any of them is read, and
// its group starts every partition it gets exactly there. Every message
// written after the ends were taken is read, however long the group takes
// to join and whatever clock its producer has.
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

	// ends are the ends of the partitions of the two topics at the start,
	// set once before ready is closed.
	ends  map[string]map[int32]int64
	ready chan struct{}
	// tookEnds, when set, is called once the ends are taken and before any
	// partition starts from them: a test writes a message into that moment.
	tookEnds func()
	// options are added to those of the client: a test cuts the reader off
	// Kafka with them.
	options []kgo.Opt

	// next is, by topic and partition, the offset after the last message
	// handed on (DEC-100133).
	mu   sync.Mutex
	next map[string]map[int32]int64
}

func newEventReader(brokers []string, bets, wallet string, h *hub, logger *slog.Logger, watchdog *obs.Watchdog, skipped *prometheus.CounterVec, leaveWithin time.Duration) *eventReader {
	return &eventReader{
		brokers: brokers, bets: bets, wallet: wallet, hub: h, logger: logger, watchdog: watchdog, skipped: skipped,
		leaveWithin: leaveWithin, ready: make(chan struct{}), next: map[string]map[int32]int64{},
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
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(r.brokers...),
		kgo.ConsumerGroup(eventsGroupPrefix + uuid.Must(uuid.NewV7()).String()),
		kgo.ConsumeTopics(r.bets, r.wallet),
		kgo.AdjustFetchOffsetsFn(r.startAtTheEnds),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(fetchMaxWait),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxPartitionBytes(fetchMaxBytes),
	}, r.options...)...)
	if err != nil {
		r.logger.Error("the reader of the personal events did not start: the players get none", "error", err.Error())
		return
	}
	defer leave(client, r.leaveWithin, r.logger)
	if !r.takeEnds(ctx, client) {
		return
	}

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		end := r.watchdog.Begin(watchdogEvents, eventsTurnTimeout)
		fetches.EachError(func(topic string, partition int32, err error) {
			r.logger.Error("kafka fetch failed", "topic", topic, "partition", partition, "error", err.Error())
		})
		fetches.EachRecord(r.read)
		fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
			if n := len(fetched.Records); n > 0 {
				r.remember(fetched.Topic, fetched.Partition, fetched.Records[n-1].Offset+1)
			}
		})
		end()
	}
}

// remember notes the offset after the last message of a partition handed
// on.
func (r *eventReader) remember(topic string, partition int32, next int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.next[topic] == nil {
		r.next[topic] = map[int32]int64{}
	}
	r.next[topic][partition] = next
}

// takeEnds asks Kafka for the ends of the partitions of the two topics until
// it answers, and returns false only when ctx is cancelled first.
func (r *eventReader) takeEnds(ctx context.Context, client *kgo.Client) bool {
	admin := kadm.NewClient(client)
	pause := retryMin
	for {
		ends, err := admin.ListEndOffsets(ctx, r.bets, r.wallet)
		if err == nil {
			err = ends.Error()
		}
		if err == nil {
			r.ends = map[string]map[int32]int64{}
			ends.Each(func(end kadm.ListedOffset) {
				if r.ends[end.Topic] == nil {
					r.ends[end.Topic] = map[int32]int64{}
				}
				r.ends[end.Topic][end.Partition] = end.Offset
			})
			if r.tookEnds != nil {
				r.tookEnds()
			}
			close(r.ready)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		r.logger.Warn("the ends of the partitions of the personal events are not known yet", "error", err.Error())
		if !sleep(ctx, pause) {
			return false
		}
		pause = min(2*pause, retryMax)
	}
}

// startAtTheEnds starts every partition the group gets at its end at the
// start, once that is known, or past the last message it handed on when
// that is further.
func (r *eventReader) startAtTheEnds(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	select {
	case <-r.ready:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for topic, partitions := range assigned {
		for partition := range partitions {
			end, known := r.ends[topic][partition]
			next, seen := r.next[topic][partition]
			switch {
			case seen && (!known || next > end):
				// A group that lost its membership gets its partitions
				// again: it goes on where it stopped, not at the start.
				partitions[partition] = kgo.NewOffset().At(next)
			case known:
				partitions[partition] = kgo.NewOffset().At(end)
			default:
				// A partition made after the start holds nothing older.
				partitions[partition] = kgo.NewOffset().AtStart()
			}
		}
	}
	return assigned, nil
}

// read hands one event to its player, or passes it by.
func (r *eventReader) read(record *kgo.Record) {
	eventType := header(record, kafkax.HeaderEventType)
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
