package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
)

// The broker of the stand, the address its clients use, and the user of the
// stand that may read every topic, as infra/check.sh signs in.
const (
	brokerPod       = "kafka-dual-role-0"
	brokerBootstrap = "kafka-kafka-bootstrap:9092"
	standKafkaUser  = "stand"
)

// dlqOffsets are the end offsets of the partitions of the dead-letter
// topics, by "topic:partition": how many messages were ever written to
// each.
type dlqOffsets map[string]int64

// readDLQOffsets reads the end offsets of every dead-letter topic with the
// tools of the broker's image. The offsets are the broker's, so a run counts
// the dead letters of a consumer whose pod it killed, whose counter went
// with the pod. The password reaches the tool on stdin, through a file
// only the shell of the call can read, which it removes whatever the tool
// does.
func readDLQOffsets(ctx context.Context, c cluster) (dlqOffsets, error) {
	encoded, err := c.kubectlIn(ctx, dataNamespace, nil, "get", "secret", "kafka-user-"+standKafkaUser, "--output=jsonpath={.data.password}")
	if err != nil {
		return nil, err
	}
	password, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("read the password of the Kafka user %s: %w", standKafkaUser, err)
	}
	properties := fmt.Sprintf("security.protocol=SASL_PLAINTEXT\nsasl.mechanism=SCRAM-SHA-512\n"+
		"sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=%q password=%q;\n",
		standKafkaUser, password)
	const file = "/tmp/kind-load-stand.properties"
	script := "umask 077; cat > " + file + " && /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server " + brokerBootstrap +
		" --command-config " + file + ` --topic '.*\.dlq' --time -1; status=$?; rm -f ` + file + "; exit $status"
	out, err := c.kubectlIn(ctx, dataNamespace, []byte(properties), "exec", "--stdin", brokerPod, "--container=kafka", "--", "sh", "-c", script)
	if err != nil {
		return nil, fmt.Errorf("read the offsets of the dead-letter topics: %w", err)
	}
	return parseDLQOffsets(out)
}

// parseDLQOffsets reads the lines of kafka-get-offsets.sh, topic:partition:
// offset, and keeps those of the dead-letter topics.
func parseDLQOffsets(out string) (dlqOffsets, error) {
	offsets := dlqOffsets{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		at := strings.LastIndex(line, ":")
		if at < 0 {
			return nil, fmt.Errorf("an offset of a dead-letter topic reads %q, want topic:partition:offset", line)
		}
		partition := line[:at]
		offset, err := strconv.ParseInt(line[at+1:], 10, 64)
		if err != nil || !strings.Contains(partition, ".dlq:") {
			return nil, fmt.Errorf("an offset of a dead-letter topic reads %q, want topic:partition:offset", line)
		}
		offsets[partition] = offset
	}
	if len(offsets) == 0 {
		return nil, fmt.Errorf("kafka-get-offsets.sh named no dead-letter topic")
	}
	return offsets, nil
}

// deadLetters is how many messages reached the dead-letter topics between
// the two readings: a partition not read before counts from 0.
func deadLetters(before, after dlqOffsets) int64 {
	var sent int64
	for partition, end := range after {
		sent += max(0, end-before[partition])
	}
	return sent
}
