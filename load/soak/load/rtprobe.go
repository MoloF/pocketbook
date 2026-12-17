package load

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

const (
	slowProbeEvery = 30 * time.Second
	badProbeEvery  = 5 * time.Second
	// probeTopics is how many topics the slow probe subscribes to: as many
	// as fit in one message of 4 KB.
	probeTopics = 80
	// A round of the slow probe asks for its topics again and again without
	// reading: probeBurst commands at once, then probePaced more at
	// probeCommandRate a second, which keeps within the 20 commands at once
	// and the 10 a second the service takes (REALTIME_COMMAND_BURST and
	// REALTIME_COMMANDS_PER_SECOND of .env.example). Half of them are
	// subscriptions, each a snapshot of every topic: some 1.5 MB in all
	// with the line of the stand, far above what the sockets hold (see
	// probeSegment), so the queue of 256 messages fills. The round lasts
	// 2.5 s: a write of the service waits for the client no longer, well
	// within its 5 s, and the close comes as 1013 and not as a write that
	// timed out. A round that did not fill the queue is followed by another,
	// probeRounds in all, probeRefill after the reading, when the bucket of
	// the commands is full again.
	probeRounds      = 3
	probeBurst       = 18
	probePaced       = 20
	probeCommandRate = 8
	probeRefill      = 2 * time.Second
	// probeQuiet is how long the slow probe waits for the next message once
	// it reads again before it decides that the round did not overflow the
	// queue.
	probeQuiet = time.Second
)

// probeEvery runs a probe at once and then every period until ctx is done.
func (rt *Realtime) probeEvery(ctx context.Context, period time.Duration, probe func(context.Context)) {
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		probe(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// badCommandProbe connects and sends a command the service does not have:
// the connection must be closed with 1008.
func (rt *Realtime) badCommandProbe(ctx context.Context) {
	conn, err := rt.dialProbe(ctx, false)
	if err != nil {
		rt.tally.probe(ctx, "unknown command", err)
		return
	}
	defer func() { _ = conn.CloseNow() }()
	if err := write(ctx, conn, `{"id":1,"op":"bet","topics":["live"]}`); err != nil {
		rt.tally.probe(ctx, "unknown command", err)
		return
	}
	code, closed := readUntilClosed(ctx, conn, harness.HangAfter)
	switch {
	case !closed:
		rt.tally.probe(ctx, "unknown command", fmt.Errorf("not closed within %s", harness.HangAfter))
	case code != websocket.StatusPolicyViolation:
		rt.tally.probe(ctx, "unknown command", fmt.Errorf("closed with %d, want 1008", code))
	default:
		rt.tally.probed(&rt.tally.badCommands)
	}
}

// slowProbe connects with a small receive buffer, subscribes to the topics
// with the largest snapshots, and then stops reading while it asks for them
// again and again: its queue in the service fills, and the service must
// close it with 1013. It reads again within the time a write of the service
// has, so that the close reaches it. A round in which the buffers of the
// sockets took everything is followed by another.
func (rt *Realtime) slowProbe(ctx context.Context) {
	failed := func(err error) { rt.tally.probe(ctx, "slow client", err) }
	conn, err := rt.dialProbe(ctx, true)
	if err != nil {
		failed(err)
		return
	}
	defer func() { _ = conn.CloseNow() }()
	subscribe, unsubscribe, err := probeCommands(rt.line.ProbeTopics(probeTopics))
	if err != nil {
		failed(err)
		return
	}
	if err := write(ctx, conn, subscribe); err != nil {
		failed(err)
		return
	}
	for round := range probeRounds {
		if round > 0 && !harness.Sleep(ctx, probeRefill) {
			return
		}
		if !floodProbe(ctx, conn, subscribe, unsubscribe) {
			return
		}
		code, closed := readUntilQuiet(ctx, conn, probeQuiet, 3*harness.HangAfter)
		if !closed {
			continue
		}
		if code != websocket.StatusTryAgainLater {
			failed(fmt.Errorf("closed with %d, want 1013", code))
			return
		}
		rt.tally.probed(&rt.tally.slowClients)
		return
	}
	failed(fmt.Errorf("not closed after %d rounds of %d commands without reading", probeRounds, probeBurst+probePaced))
}

// probeCommands are the subscription and the unsubscription of the slow
// probe: the same topics, so that every round asks for every snapshot again.
func probeCommands(topics []string) (subscribe, unsubscribe string, err error) {
	if len(topics) == 0 {
		return "", "", errors.New("the line has no topic to subscribe to")
	}
	list, err := json.Marshal(topics)
	if err != nil {
		return "", "", err
	}
	return `{"id":1,"op":"subscribe","topics":` + string(list) + `}`,
		`{"id":2,"op":"unsubscribe","topics":` + string(list) + `}`, nil
}

// floodProbe sends the commands of one round on the schedule, without
// reading. It reports whether the scenario goes on; a write that fails ends
// the round, and the close is waited for all the same.
func floodProbe(ctx context.Context, conn *websocket.Conn, subscribe, unsubscribe string) bool {
	started := time.Now()
	for i, at := range probeSchedule() {
		if !harness.Sleep(ctx, time.Until(started.Add(at))) {
			return false
		}
		command := subscribe
		if i%2 == 0 {
			command = unsubscribe
		}
		if err := write(ctx, conn, command); err != nil {
			return true
		}
	}
	return true
}

// probeSchedule is when the commands of a round of the slow probe go, from
// its start: probeBurst at once, then probePaced at probeCommandRate a
// second.
func probeSchedule() []time.Duration {
	schedule := make([]time.Duration, 0, probeBurst+probePaced)
	for range probeBurst {
		schedule = append(schedule, 0)
	}
	for i := 1; i <= probePaced; i++ {
		schedule = append(schedule, time.Duration(i)*time.Second/probeCommandRate)
	}
	return schedule
}

// dialProbe connects as the probe user; small asks for the small receive
// buffer of the slow probe.
func (rt *Realtime) dialProbe(ctx context.Context, small bool) (*websocket.Conn, error) {
	signed, _, err := rt.tickets.ticket(ctx, rt.probe)
	if err != nil {
		return nil, err
	}
	return dialRealtime(ctx, rt.wsURL, signed, small)
}
