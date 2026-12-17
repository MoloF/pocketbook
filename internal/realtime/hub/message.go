package hub

import (
	"encoding/json"
	"fmt"
)

// The codes of an error message. The connection stays open, and the command
// changes nothing.
const (
	codeTooManyTopics = "TOO_MANY_TOPICS"
	codeBadTopic      = "BAD_TOPIC"
)

// The server's messages, each one JSON object in one text frame. The fields
// are in the order the protocol writes them.

type replyMessage struct {
	ID   *int64 `json:"id,omitempty"`
	Type string `json:"type"`
	Code string `json:"code,omitempty"`
}

type topicMessage struct {
	Type  string `json:"type"`
	Topic string `json:"topic"`
	Seq   int64  `json:"seq"`
	Data  any    `json:"data"`
}

type eventMessage struct {
	Type string `json:"type"`
	Data any    `json:"data"`
}

func encode(message any) []byte {
	data, err := json.Marshal(message)
	if err != nil {
		// Every message is made of strings and numbers the service built
		// itself: a failure is a bug, not a state to run on in.
		panic(fmt.Sprintf("realtime: encode a message: %v", err))
	}
	return data
}

func ackFrame(id int64) []byte {
	return encode(replyMessage{ID: &id, Type: "ack"})
}

func pongFrame(id *int64) []byte {
	return encode(replyMessage{ID: id, Type: "pong"})
}

func errorFrame(id int64, code string) []byte {
	return encode(replyMessage{ID: &id, Type: "error", Code: code})
}

func snapshotFrame(topic string, seq int64, data any) []byte {
	return encode(topicMessage{Type: "snapshot", Topic: topic, Seq: seq, Data: data})
}

func deltaFrame(topic string, seq int64, data any) []byte {
	return encode(topicMessage{Type: "delta", Topic: topic, Seq: seq, Data: data})
}

func eventFrame(data any) []byte {
	return encode(eventMessage{Type: "event", Data: data})
}
