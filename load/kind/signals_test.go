package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

func durationOf(d time.Duration) profile.Duration {
	return profile.Duration(d)
}

func TestStepMeans(t *testing.T) {
	s := series{points: []measure.Point{
		{At: -5 * time.Second, Value: 100},
		{At: 0, Value: 1}, {At: 30 * time.Second, Value: 3},
		{At: 60 * time.Second, Value: 10},
		{At: 3 * time.Minute, Value: 100},
	}}
	got := stepMeans(s, 3, time.Minute)
	if got[0] == nil || *got[0] != 2 || got[1] == nil || *got[1] != 10 || got[2] != nil {
		t.Errorf("stepMeans = %v, want 2, 10 and none: the warm-up and what is past the last step are out", got)
	}
}

func TestTopSignals(t *testing.T) {
	values := map[string]float64{
		"cpu_cores pocketbook/wallet": 0.9, "cpu_cores data/postgres": 1.2, "cpu_cores pocketbook/bff": 0.3,
		"cpu_throttled_share pocketbook/wallet": 0.5, "outbox_age_s": 2,
	}
	if got := topSignals(values, "cpu_cores", 2); !reflect.DeepEqual(got, []string{"cpu_cores data/postgres", "cpu_cores pocketbook/wallet"}) {
		t.Errorf("topSignals = %v", got)
	}
	if got := listed(values, topSignals(values, "cpu_throttled_share", 3), 0.1); got != "pocketbook/wallet 0.5" {
		t.Errorf("listed = %q", got)
	}
	if got := listed(values, nil, 0); got != "-" {
		t.Errorf("listed of nothing = %q, want -", got)
	}
}

func TestSignalName(t *testing.T) {
	s := standSignal{name: "cpu_cores", by: []string{"namespace", "container"}}
	if got := signalName(s, map[string]string{"namespace": "data", "container": "postgres"}); got != "cpu_cores data/postgres" {
		t.Errorf("signalName = %q", got)
	}
	if got := signalName(standSignal{name: "outbox_age_s"}, map[string]string{"x": "y"}); got != "outbox_age_s" {
		t.Errorf("signalName of one series = %q", got)
	}
}
