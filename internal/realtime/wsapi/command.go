package wsapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// The commands a client may send.
const (
	opSubscribe   = "subscribe"
	opUnsubscribe = "unsubscribe"
	opPing        = "ping"
)

// command is a client's message.
type command struct {
	// ID is the number the answer to the command carries: subscribe and
	// unsubscribe have one, ping may.
	ID     *int64   `json:"id"`
	Op     string   `json:"op"`
	Topics []string `json:"topics"`
}

// errBadCommand is anything a client sends that is none of its three
// commands: the connection is closed with 1008.
var errBadCommand = errors.New("not a command")

// parseCommand reads one command strictly. A field it does not know, a value
// of the wrong type, a second value after the object or an op that is none of
// the three is errBadCommand.
func parseCommand(data []byte) (command, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var c command
	if err := decoder.Decode(&c); err != nil {
		return command{}, fmt.Errorf("%w: %w", errBadCommand, err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return command{}, fmt.Errorf("%w: more than one JSON value", errBadCommand)
	}
	switch c.Op {
	case opSubscribe, opUnsubscribe:
		if c.ID == nil {
			return command{}, fmt.Errorf("%w: %s without id", errBadCommand, c.Op)
		}
	case opPing:
		if len(c.Topics) > 0 {
			return command{}, fmt.Errorf("%w: ping with topics", errBadCommand)
		}
	default:
		return command{}, fmt.Errorf("%w: unknown op %q", errBadCommand, c.Op)
	}
	return c, nil
}
