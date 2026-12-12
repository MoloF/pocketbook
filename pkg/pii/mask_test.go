package pii

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// T-0015 AC-05: a personal value prints as the mask whatever prints it.
func TestStringPrintsTheMask(t *testing.T) {
	value := String("marker-ac05@example.test")
	for _, printed := range []string{
		fmt.Sprint(value),
		fmt.Sprintf("%v %+v %#v %s %q %x %X %10s", value, value, value, value, value, value, value, value),
		fmt.Sprintf("%v", struct{ Email String }{value}),
		fmt.Sprintf("%+v", struct{ Email String }{value}),
		fmt.Sprintf("%#v", struct{ Email String }{value}),
	} {
		if strings.Contains(printed, "marker-ac05") || strings.Contains(printed, fmt.Sprintf("%x", "marker-ac05")) {
			t.Errorf("printed %q", printed)
		}
		if !strings.Contains(printed, Mask) {
			t.Errorf("printed %q, want the mask in it", printed)
		}
	}
	body, err := json.Marshal(struct{ Email String }{value})
	if err != nil || strings.Contains(string(body), "marker-ac05") {
		t.Errorf("JSON %s, %v", body, err)
	}
	var line bytes.Buffer
	slog.New(slog.NewJSONHandler(&line, nil)).Info("x", "note", value)
	if strings.Contains(line.String(), "marker-ac05") || !strings.Contains(line.String(), Mask) {
		t.Errorf("slog without ReplaceAttr wrote %s", line.String())
	}
	if value.Reveal() != "marker-ac05@example.test" {
		t.Errorf("Reveal = %q", value.Reveal())
	}
}

// T-0015 AC-05: an attribute named as personal data is masked by its last
// segment, in any case.
func TestReplaceAttrMasksSensitiveKeys(t *testing.T) {
	tests := []struct {
		key  string
		mask bool
	}{
		{"email", true},
		{"user.email", true},
		{"Full_Name", true},
		{"player.DOCUMENT_NUMBER", true},
		{"authorization", true},
		{"emails", false},
		{"email_hmac_length", false},
		{"method", false},
		{"player_id", false},
	}
	for _, tt := range tests {
		got := ReplaceAttr(nil, slog.String(tt.key, "marker"))
		if masked := got.Value.String() == Mask; masked != tt.mask {
			t.Errorf("ReplaceAttr(%q) = %q, want masked %v", tt.key, got.Value.String(), tt.mask)
		}
	}
	// An attribute of any name inside a group named as personal data.
	for _, groups := range [][]string{{"email"}, {"request", "Full_Name"}, {"user.document_number"}} {
		if got := ReplaceAttr(groups, slog.String("value", "marker")); got.Value.String() != Mask {
			t.Errorf("ReplaceAttr in the groups %v = %q, want the mask", groups, got.Value.String())
		}
	}
	if got := ReplaceAttr([]string{"request"}, slog.String("method", "GET")); got.Value.String() != "GET" {
		t.Errorf("ReplaceAttr in the group request masked %q", got.Key)
	}
}

// T-0015, round 2: a group named as personal data is masked whole, in a
// call and under WithGroup; its neighbours are not.
func TestAGroupNamedAsPersonalDataIsMasked(t *testing.T) {
	var lines bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&lines, &slog.HandlerOptions{ReplaceAttr: ReplaceAttr}))
	logger.Info("x", slog.Group("email", "addr", "marker-group@example.test", "domain", "marker-domain"), "method", "GET")
	logger.WithGroup("full_name").Info("y", "first", "marker-first", "last", "marker-last")
	if strings.Contains(lines.String(), "marker") {
		t.Fatalf("a group named as personal data is logged: %s", lines.String())
	}
	if strings.Count(lines.String(), Mask) != 4 || !strings.Contains(lines.String(), `"method":"GET"`) {
		t.Fatalf("want four masks and the method: %s", lines.String())
	}
}

// The processor attributes/pii of the Collector deletes the attributes
// SensitiveKeys names, and no others: one list in the code and one in the
// Collector, held equal here. A name added to one only fails this test.
func TestCollectorDeletesTheSensitiveKeys(t *testing.T) {
	data, err := os.ReadFile("../../deploy/compose/otel-collector.yaml")
	if err != nil {
		t.Fatal(err)
	}
	listed := collectorKeys(t, string(data))
	want := slices.Clone(SensitiveKeys)
	slices.Sort(want)
	if !slices.Equal(listed, want) {
		t.Fatalf("attributes/pii of the Collector deletes %v, SensitiveKeys are %v", listed, want)
	}
	pattern := regexp.MustCompile(collectorPattern(t, string(data)))
	for _, key := range []string{"email", "user.email", "Full_Name", "http.request.header.authorization"} {
		if !pattern.MatchString(key) {
			t.Errorf("the pattern of the Collector keeps %q", key)
		}
	}
	for _, key := range []string{"emails", "rpc.status_code", "player_id", "ledger.operation"} {
		if pattern.MatchString(key) {
			t.Errorf("the pattern of the Collector deletes %q", key)
		}
	}
}

// collectorPattern reads the one pattern of the processor attributes/pii.
func collectorPattern(t *testing.T, config string) string {
	t.Helper()
	found := regexp.MustCompile(`(?m)^\s+pattern: '([^']+)'$`).FindAllStringSubmatch(config, -1)
	if len(found) != 1 {
		t.Fatalf("the Collector has %d patterns, want the one of attributes/pii", len(found))
	}
	return found[0][1]
}

// collectorKeys reads the names in the alternation of the pattern, sorted.
func collectorKeys(t *testing.T, config string) []string {
	t.Helper()
	pattern := collectorPattern(t, config)
	inner := regexp.MustCompile(`\(([a-z_|]+)\)\$$`).FindStringSubmatch(pattern)
	if inner == nil {
		t.Fatalf("the pattern %q has no alternation of names at its end", pattern)
	}
	keys := strings.Split(inner[1], "|")
	slices.Sort(keys)
	return keys
}
