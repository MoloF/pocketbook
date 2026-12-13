package standtest

import (
	"context"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The topics of the stand exist because deploy/compose/kafka/topics.sh
// declares them, and `make up` runs that script inside the container of the
// broker. The tests below read its list and then run it the same way, on a
// broker of the image of the stand.

// The script of the topics, from the directory of this package, and the path
// compose.yaml mounts it at.
const (
	topicsScriptFile = "../../deploy/compose/kafka/topics.sh"
	topicsScriptPath = "/opt/pocketbook/topics.sh"
)

// declaration is the list of the script read into the settings of every
// topic: the name of a topic, and the settings it is created and checked
// with, the cleanup policy among them.
type declaration struct {
	partitions int32
	topics     map[string]map[string]string
}

var (
	topicsBlock     = regexp.MustCompile(`(?s)\ntopics="\n(.*?)\n"\n`)
	topicsPartition = regexp.MustCompile(`(?m)^partitions=(\d+)$`)
)

// readDeclaration reads the list of topics.sh: the entries of its variable
// `topics`, each `name:policy` with the settings of its own after a second
// colon, and the number of partitions every topic gets.
func readDeclaration(t *testing.T) declaration {
	t.Helper()
	script := readFile(t, topicsScriptFile)

	partitions := topicsPartition.FindStringSubmatch(script)
	if partitions == nil {
		t.Fatalf("%s does not say how many partitions a topic gets", topicsScriptFile)
	}
	number, err := strconv.Atoi(partitions[1])
	if err != nil || number <= 0 {
		t.Fatalf("%s declares %q partitions a topic", topicsScriptFile, partitions[1])
	}

	block := topicsBlock.FindStringSubmatch(script)
	if block == nil {
		t.Fatalf("%s has no list of topics", topicsScriptFile)
	}
	declared := declaration{partitions: int32(number), topics: map[string]map[string]string{}}
	for _, entry := range strings.Fields(block[1]) {
		name, rest, found := strings.Cut(entry, ":")
		if !found {
			t.Fatalf("%s: the entry %q names no cleanup policy", topicsScriptFile, entry)
		}
		policy, own, _ := strings.Cut(rest, ":")
		settings := map[string]string{"cleanup.policy": policy}
		for _, setting := range strings.Split(own, ",") {
			if setting == "" {
				continue
			}
			key, value, found := strings.Cut(setting, "=")
			if !found {
				t.Fatalf("%s: the setting %q of %s has no value", topicsScriptFile, setting, name)
			}
			settings[key] = value
		}
		declared.topics[name] = settings
	}
	return declared
}

// T-0011: the list of the script is the table of topics of the spec. The
// settings are written out here as the stage asks for them, so that a change
// to the script is a change to this test as well.
func TestTopicsOfTheStandAreDeclared(t *testing.T) {
	declared := readDeclaration(t)

	if !strings.Contains(readCompose(t), "      - ./kafka/topics.sh:"+topicsScriptPath+":ro\n") {
		t.Errorf("%s does not mount the script at %s: the tests run it at another path than the stand", composeFile, topicsScriptPath)
	}

	tests := []struct {
		topic    string
		settings map[string]string
	}{
		{topic: "feed.odds", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "feed.results", settings: map[string]string{"cleanup.policy": "delete"}},
		// The descriptions of the matches: line-service reads them from the
		// start as it reads line.odds, and on the same clock of compaction.
		{topic: "feed.events", settings: map[string]string{
			"cleanup.policy":            "compact",
			"segment.ms":                "600000",
			"min.cleanable.dirty.ratio": "0.1",
			"delete.retention.ms":       "3600000",
		}},
		// The copy of the line: every new consumer reads it from the start
		// and only the latest message of a key matters to it. It is
		// compacted on a clock of its own, which topics.sh writes down.
		{topic: "line.odds", settings: map[string]string{
			"cleanup.policy":            "compact",
			"segment.ms":                "600000",
			"min.cleanable.dirty.ratio": "0.1",
			"delete.retention.ms":       "3600000",
		}},
		{topic: "player.events", settings: map[string]string{"cleanup.policy": "compact"}},
		{topic: "bet.events", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "wallet.events", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "settlement.events", settings: map[string]string{"cleanup.policy": "delete"}},
		// The dead-letter topic of every consumer that runs: those of
		// wallet-service, which reads settlement.events too; those of
		// line-service, which reads feed.odds, feed.results and
		// feed.events; and those of settlement-service, which reads
		// feed.results, sharing its dead-letter topic with line-service,
		// and bet.events. None of them is compacted, whatever its source
		// is: every message in it is an alert of its own.
		{topic: "player.events.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "line.odds.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "settlement.events.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "feed.odds.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "feed.results.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "feed.events.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
		{topic: "bet.events.dlq", settings: map[string]string{"cleanup.policy": "delete"}},
	}
	for _, tt := range tests {
		t.Run(tt.topic, func(t *testing.T) {
			settings, found := declared.topics[tt.topic]
			if !found {
				t.Fatalf("%s declares no topic %s", topicsScriptFile, tt.topic)
			}
			if !maps.Equal(settings, tt.settings) {
				t.Errorf("%s is declared with %v, want %v", tt.topic, settings, tt.settings)
			}
		})
	}
	known := map[string]bool{}
	for _, tt := range tests {
		known[tt.topic] = true
	}
	for _, topic := range slices.Sorted(maps.Keys(declared.topics)) {
		if !known[topic] {
			t.Errorf("%s declares the topic %s, which this test does not know", topicsScriptFile, topic)
		}
	}
}

// T-0011: `make up` gets the topics of the stand from a broker that has
// none, and fails when a topic of the broker is not as the list declares it.
// The script is run here the way the Makefile runs it: inside the container
// of the broker, with the address of the broker as its argument.
func TestTopicsScriptDeclaresTheTopicsOnTheBroker(t *testing.T) {
	declared := readDeclaration(t)

	stand, err := start(Config{Kafka: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stand.terminate(); err != nil {
			t.Error(err)
		}
	})
	ctx := context.Background()
	broker := stand.KafkaBrokers(t)[0]

	if err := stand.kafka.container.CopyFileToContainer(ctx, topicsScriptFile, topicsScriptPath, 0o644); err != nil {
		t.Fatalf("copy the script into the container of the broker: %v", err)
	}
	runScript := func(t *testing.T) (int, string) {
		t.Helper()
		code, output, err := stand.kafka.container.Exec(ctx, []string{"sh", topicsScriptPath, broker}, tcexec.Multiplexed())
		if err != nil {
			t.Fatalf("run the script in the container of the broker: %v", err)
		}
		text, err := io.ReadAll(output)
		if err != nil {
			t.Fatalf("read what the script printed: %v", err)
		}
		return code, string(text)
	}

	// A broker that has no topic at all gets every topic of the list.
	code, output := runScript(t)
	t.Log(output)
	if code != 0 {
		t.Fatalf("the script failed on a broker without topics, exit code %d", code)
	}
	for _, topic := range slices.Sorted(maps.Keys(declared.topics)) {
		if !strings.Contains(output, "topics: created "+topic+"\n") {
			t.Errorf("the script did not say that it created %s", topic)
		}
	}

	// And they are on the broker as the list declares them. The script
	// checks that itself; here the broker is asked.
	client, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	topics, err := admin.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ask the broker for its topics: %v", err)
	}
	configs, err := admin.DescribeTopicConfigs(ctx, slices.Sorted(maps.Keys(declared.topics))...)
	if err != nil {
		t.Fatalf("ask the broker for the settings of its topics: %v", err)
	}
	for _, topic := range slices.Sorted(maps.Keys(declared.topics)) {
		detail, found := topics[topic]
		switch {
		case !found || detail.Err != nil:
			t.Errorf("the broker does not serve the topic %s: %v", topic, detail.Err)
			continue
		case int32(len(detail.Partitions)) != declared.partitions:
			t.Errorf("the topic %s has %d partitions, want %d", topic, len(detail.Partitions), declared.partitions)
		}
		settings := declared.topics[topic]
		for _, setting := range slices.Sorted(maps.Keys(settings)) {
			want := settings[setting]
			if have := topicSetting(t, configs, topic, setting); have != want {
				t.Errorf("the topic %s has %s=%s, want %s", topic, setting, have, want)
			}
		}
	}

	// Run again, the script creates nothing and the check passes: that is
	// what a `make up` on a stand that is already up does.
	code, output = runScript(t)
	if code != 0 {
		t.Fatalf("the script failed on the broker it had just set up, exit code %d:\n%s", code, output)
	}
	if strings.Contains(output, "topics: created ") {
		t.Errorf("the script created a topic a second time:\n%s", output)
	}

	// A topic that exists with another value of a setting fails the script,
	// and with it `make up`: the stand keeps no data, so the answer is
	// `make down` and `make up`.
	const (
		topic   = "line.odds"
		setting = "delete.retention.ms"
	)
	other := "86400000"
	if _, err := admin.AlterTopicConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: setting, Value: &other}}, topic); err != nil {
		t.Fatalf("change %s of %s: %v", setting, topic, err)
	}
	code, output = runScript(t)
	if code == 0 {
		t.Fatalf("the script passed a %s with %s=%s:\n%s", topic, setting, other, output)
	}
	if want := fmt.Sprintf("topics: %s is declared with %s=%s, not with %s=%s", topic, setting, other, setting, declared.topics[topic][setting]); !strings.Contains(output, want) {
		t.Errorf("the script said %q, want it to say %q", output, want)
	}
}

// topicSetting returns the value the broker has for one setting of a topic.
func topicSetting(t *testing.T, configs []kadm.ResourceConfig, topic, setting string) string {
	t.Helper()
	for _, resource := range configs {
		if resource.Name != topic {
			continue
		}
		if resource.Err != nil {
			t.Fatalf("the settings of %s: %v", topic, resource.Err)
		}
		for _, config := range resource.Configs {
			if config.Key == setting {
				return config.MaybeValue()
			}
		}
	}
	return ""
}
