package hub

import (
	"slices"

	"github.com/MoloF/pocketbook/internal/realtime/line"
)

// Subscribe adds the topics to the client's subscription: ack, then a
// snapshot of every topic it did not have. A command that names something
// other than a topic is refused whole with BAD_TOPIC, and one that would take
// the client beyond its topics with TOO_MANY_TOPICS; neither changes the
// subscription.
func (h *Hub) Subscribe(c *Client, id int64, topics []string) {
	if !validTopics(topics) {
		c.enqueue("", errorFrame(id, codeBadTopic))
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var added []string
	for _, topic := range topics {
		if _, has := c.topics[topic]; !has && !slices.Contains(added, topic) {
			added = append(added, topic)
		}
	}
	if len(c.topics)+len(added) > h.limits.Topics {
		c.enqueue("", errorFrame(id, codeTooManyTopics))
		return
	}
	c.enqueue("", ackFrame(id))
	for _, topic := range added {
		state := h.topics[topic]
		if state == nil {
			state = &topicState{subscribers: map[*Client]struct{}{}}
			h.topics[topic] = state
		}
		state.subscribers[c] = struct{}{}
		c.topics[topic] = struct{}{}
		// The hub's lock keeps every delta of the topic out while the
		// snapshot is read.
		c.enqueue("", snapshotFrame(topic, state.seq, h.line.Snapshot(topic)))
	}
}

// Unsubscribe takes the topics out of the client's subscription and answers
// ack; a topic it does not have is passed by. A command that names something
// other than a topic is refused whole with BAD_TOPIC.
func (h *Hub) Unsubscribe(c *Client, id int64, topics []string) {
	if !validTopics(topics) {
		c.enqueue("", errorFrame(id, codeBadTopic))
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, topic := range topics {
		if _, has := c.topics[topic]; has {
			h.leave(c, topic)
		}
	}
	c.enqueue("", ackFrame(id))
}

func validTopics(topics []string) bool {
	return !slices.ContainsFunc(topics, func(t string) bool { return !line.ValidTopic(t) })
}

// leave takes the client out of the topic. The caller holds mu.
func (h *Hub) leave(c *Client, topic string) {
	delete(c.topics, topic)
	if state := h.topics[topic]; state != nil {
		delete(state.subscribers, c)
		if len(state.subscribers) == 0 {
			delete(h.topics, topic)
		}
	}
}
