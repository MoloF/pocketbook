package main

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// The namespaces a run judges: Pocketbook's processes, and the stack around
// them, the operators, the data and what watches them. The cluster's own,
// kube-system and the storage of kind, are the node's.
const (
	appNamespace    = "pocketbook"
	dataNamespace   = "data"
	stackNamespaces = "operators|data|observability"
	judgedPods      = `namespace=~"` + appNamespace + "|" + stackNamespaces + `", pod!~"` + jobPrefix + `.*"`
	judged          = judgedPods + `, container!="", container!="POD"`
)

const mib = 1 << 20

// window is the part of a run the stand is read over: the run from the
// creation of the Job of k6 to its end, the load inside it after the
// players are signed up and the site warmed up.
type window struct {
	runStart, loadStart, loadEnd time.Time
	// The age of the ledger check is not judged from notJudgedFrom to
	// notJudgedTo: a fault that stops wallet-service grows it by design.
	notJudgedFrom, notJudgedTo time.Time
}

func (w window) load() time.Duration {
	return w.loadEnd.Sub(w.loadStart)
}

// containerMemory is a container's memory over the load: its working set,
// and its RSS, which its limit judges. The kernel gives the cache of files
// in the working set back before it kills a container for memory.
type containerMemory struct {
	Namespace string  `json:"namespace"`
	Pod       string  `json:"pod"`
	Container string  `json:"container"`
	PeakMiB   float64 `json:"peak_mib"`
	// RSSPeakMiB is the peak of its anonymous memory, container_memory_rss.
	// NoRSS is a container Prometheus had no RSS of: its working set, the
	// higher measure, stands for it.
	RSSPeakMiB float64 `json:"rss_peak_mib"`
	NoRSS      bool    `json:"no_rss,omitempty"`
	// LimitMiB is its memory limit, 0 when it has none.
	LimitMiB float64 `json:"limit_mib,omitempty"`
	// SlopeMiBPerMin is the Theil-Sen slope of the floor of its working set
	// over the last two thirds of the load (memoryFloor). NoSlope is a
	// container whose floor had too few points for one: a load too short,
	// or a container made late in it.
	SlopeMiBPerMin float64 `json:"slope_mib_per_min"`
	NoSlope        bool    `json:"no_slope,omitempty"`
}

// judgedMiB is the peak its limit judges: its RSS, or its working set when
// it has none.
func (c containerMemory) judgedMiB() float64 {
	if c.NoRSS {
		return c.PeakMiB
	}
	return c.RSSPeakMiB
}

// memoryFloorSpan is how far back the floor of a container's memory takes
// its lowest sample. Memory saws with its collections, Tempo's by 60 MiB
// either way within minutes, and falls when Tempo lets its blocks go, every
// five minutes (complete_block_timeout in deploy/compose/tempo.yaml). Over
// five minutes a floor sometimes held no trough: in a steady run of 30
// minutes with no trend Tempo's floor rose 1.35 MiB a minute; over ten, two
// of those cycles, it stayed flat in both runs measured. A leak lifts the
// floor as fast as the samples, whatever the span.
const memoryFloorSpan = 10 * time.Minute

// memoryFloor lowers every sample of the last two thirds of the load to the
// lowest of the memoryFloorSpan up to it, so that the slope is that of what
// stays, not of where a collection happened to fall. It starts once a whole
// span lies behind a sample: before, the floor would hold the first sample
// and flatten a leak.
func memoryFloor(points []measure.Point, load time.Duration) []measure.Point {
	var floor []measure.Point
	for _, p := range points {
		if p.At < max(load/3, memoryFloorSpan) || p.At > load {
			continue
		}
		lowest := p.Value
		for _, q := range points {
			if q.At > p.At-memoryFloorSpan && q.At < p.At {
				lowest = min(lowest, q.Value)
			}
		}
		floor = append(floor, measure.Point{At: p.At, Value: lowest})
	}
	return floor
}

// processGoroutines is a Go process's goroutines over the load, less the
// requests and connections in flight, as the soak judges them.
type processGoroutines struct {
	Pod         string  `json:"pod"`
	SlopePerMin float64 `json:"slope_per_min"`
	// NoSlope is a process whose floor had too few points for a slope.
	NoSlope    bool    `json:"no_slope,omitempty"`
	FloorStart float64 `json:"floor_start"`
	FloorEnd   float64 `json:"floor_end"`
}

// restart is a container that restarted during the run, or a pod made anew
// in it: an evicted pod comes back as another, with its counters at 0.
type restart struct {
	Container string `json:"container"`
	Restarts  int    `json:"restarts"`
	OOMKilled bool   `json:"oom_killed"`
	Created   bool   `json:"created,omitempty"`
}

// standOutcome is what a run read of the stand: in Prometheus, and the dead
// letters in the offsets of their topics.
type standOutcome struct {
	Memory              []containerMemory   `json:"memory"`
	Goroutines          []processGoroutines `json:"goroutines"`
	Restarts            []restart           `json:"restarts"`
	InvariantViolations float64             `json:"ledger_invariant_violations"`
	// ReconcileAgeWorstS is how old the last full check of the ledger got
	// during the run, nil when the run was too short to tell: invariants of
	// 0 from a check that does not run prove nothing. ReconcileNever is a
	// run long enough for a check that saw none, whose age is then the run.
	ReconcileAgeWorstS *float64 `json:"reconcile_age_worst_s"`
	ReconcileNever     bool     `json:"reconcile_never,omitempty"`
	// DeadLetters are the messages written to the dead-letter topics from
	// before the load to its end, by the broker's offsets.
	DeadLetters float64 `json:"dlq_messages"`
}

// wallet-service checks its ledger every reconcileEvery on the stand, the
// default of WALLET_RECONCILE_INTERVAL; reconcileGrace is the time a check
// may take beyond it, and its start after the service's.
const (
	reconcileEvery = time.Minute
	reconcileGrace = time.Minute
)

// readStand reads the stand's containers, processes and money over w.
func readStand(ctx context.Context, p prometheus, w window) (standOutcome, error) {
	var (
		o   standOutcome
		err error
	)
	if o.Memory, err = readMemory(ctx, p, w); err != nil {
		return o, err
	}
	if o.Goroutines, err = readGoroutines(ctx, p, w); err != nil {
		return o, err
	}
	if o.Restarts, err = readRestarts(ctx, p, w); err != nil {
		return o, err
	}
	invariants, err := p.queryRange(ctx, `max(ledger_invariant_violations{namespace="`+appNamespace+`"})`, w.runStart, w.loadEnd, w.loadStart)
	if err != nil {
		return o, err
	}
	o.InvariantViolations = highest(invariants)
	checks, err := p.queryRange(ctx, `max(ledger_reconcile_last_success_timestamp_seconds{namespace="`+appNamespace+`"})`,
		w.runStart, w.loadEnd, w.loadStart)
	if err != nil {
		return o, err
	}
	var points []measure.Point
	if len(checks) > 0 {
		points = judgedPoints(checks[0].points, w)
	}
	o.ReconcileAgeWorstS, o.ReconcileNever = reconcileAge(points, w.loadStart, w.loadEnd.Sub(w.runStart))
	return o, nil
}

// judgedPoints leaves out the samples of the window's time not judged.
func judgedPoints(points []measure.Point, w window) []measure.Point {
	if w.notJudgedFrom.IsZero() {
		return points
	}
	var judged []measure.Point
	for _, p := range points {
		at := w.loadStart.Add(p.At)
		if at.Before(w.notJudgedFrom) || at.After(w.notJudgedTo) {
			judged = append(judged, p)
		}
	}
	return judged
}

// reconcileAge is the oldest the last check of the ledger got in a run of
// the length, from the samples of its time, each at its moment since
// origin. A service that has not checked yet shows 0, which is no check
// and no age: such samples are left out. A run that saw no check at all is
// too short to tell, or, longer than a check and its grace, never checked:
// its age is then the whole run.
func reconcileAge(checks []measure.Point, origin time.Time, run time.Duration) (worst *float64, never bool) {
	for _, c := range checks {
		if c.Value <= 0 {
			continue
		}
		age := float64(origin.Add(c.At).Unix()) - c.Value
		if worst == nil || age > *worst {
			worst = &age
		}
	}
	if worst != nil || run <= reconcileEvery+reconcileGrace {
		return worst, false
	}
	whole := run.Seconds()
	return &whole, true
}

func readMemory(ctx context.Context, p prometheus, w window) ([]containerMemory, error) {
	sets, err := p.queryRange(ctx, `max by (namespace, pod, container) (container_memory_working_set_bytes{`+judged+`})`, w.loadStart, w.loadEnd, w.loadStart)
	if err != nil {
		return nil, err
	}
	limits, err := p.query(ctx, `max by (namespace, pod, container) (kube_pod_container_resource_limits{resource="memory", `+judged+`})`, w.loadEnd)
	if err != nil {
		return nil, err
	}
	limitOf := map[string]float64{}
	for _, l := range limits {
		limitOf[containerName(l.labels)] = l.points[0].Value / mib
	}
	rss, err := p.queryRange(ctx, `max by (namespace, pod, container) (container_memory_rss{`+judged+`})`, w.loadStart, w.loadEnd, w.loadStart)
	if err != nil {
		return nil, err
	}
	rssPeakOf := map[string]float64{}
	for _, s := range rss {
		rssPeakOf[containerName(s.labels)] = highest([]series{s}) / mib
	}
	memory := make([]containerMemory, 0, len(sets))
	for _, s := range sets {
		inMiB := make([]measure.Point, len(s.points))
		for i, point := range s.points {
			inMiB[i] = measure.Point{At: point.At, Value: point.Value / mib}
		}
		slope, measured := measure.TheilSen(memoryFloor(inMiB, w.load()))
		rssPeak, found := rssPeakOf[containerName(s.labels)]
		memory = append(memory, containerMemory{
			Namespace: s.labels["namespace"], Pod: s.labels["pod"], Container: s.labels["container"],
			PeakMiB:        highest([]series{{points: inMiB}}),
			RSSPeakMiB:     rssPeak,
			NoRSS:          !found,
			LimitMiB:       limitOf[containerName(s.labels)],
			SlopeMiBPerMin: slope,
			NoSlope:        !measured,
		})
	}
	slices.SortFunc(memory, func(a, b containerMemory) int {
		return strings.Compare(a.Namespace+"/"+a.Pod+"/"+a.Container, b.Namespace+"/"+b.Pod+"/"+b.Container)
	})
	return memory, nil
}

// readGoroutines takes the goroutines of every Go process of Pocketbook,
// less BFF's requests in flight and two goroutines a connection of
// realtime-service, its reader and its writer: those come and go with the
// load, and a leak is what stays.
func readGoroutines(ctx context.Context, p prometheus, w window) ([]processGoroutines, error) {
	read := func(query string) (map[string][]measure.Point, error) {
		found, err := p.queryRange(ctx, query, w.runStart, w.loadEnd, w.loadStart)
		byPod := map[string][]measure.Point{}
		for _, s := range found {
			byPod[s.labels["pod"]] = s.points
		}
		return byPod, err
	}
	goroutines, err := read(`max by (pod) (go_goroutines{namespace="` + appNamespace + `"})`)
	if err != nil {
		return nil, err
	}
	inFlight, err := read(`max by (pod) (bff_requests_in_flight{namespace="` + appNamespace + `"})`)
	if err != nil {
		return nil, err
	}
	connections, err := read(`sum by (pod) (realtime_connections{namespace="` + appNamespace + `"})`)
	if err != nil {
		return nil, err
	}
	processes := make([]processGoroutines, 0, len(goroutines))
	for pod, points := range goroutines {
		own := less(less(points, inFlight[pod], 1), connections[pod], 2)
		floor := measure.GoroutineFloor(own, w.load())
		slope, measured := measure.TheilSen(floor)
		g := processGoroutines{Pod: pod, SlopePerMin: slope, NoSlope: !measured}
		if len(floor) > 0 {
			g.FloorStart, g.FloorEnd = floor[0].Value, floor[len(floor)-1].Value
		}
		processes = append(processes, g)
	}
	slices.SortFunc(processes, func(a, b processGoroutines) int { return strings.Compare(a.Pod, b.Pod) })
	return processes, nil
}

// less subtracts times the samples of other from those of points taken at
// the same moment; a moment other has no sample of subtracts nothing.
func less(points, other []measure.Point, times float64) []measure.Point {
	at := make(map[time.Duration]float64, len(other))
	for _, o := range other {
		at[o.At] = o.Value
	}
	own := make([]measure.Point, len(points))
	for i, p := range points {
		own[i] = measure.Point{At: p.At, Value: p.Value - times*at[p.At]}
	}
	return own
}

// readRestarts finds the containers that restarted during the run, and of
// those the ones the kernel last killed for memory.
func readRestarts(ctx context.Context, p prometheus, w window) ([]restart, error) {
	query := `max by (namespace, pod, container) (kube_pod_container_status_restarts_total{` + judged + `})`
	counts, err := p.queryRange(ctx, query, w.runStart, w.loadEnd, w.loadStart)
	if err != nil {
		return nil, err
	}
	killed, err := p.query(ctx, `max by (namespace, pod, container) (kube_pod_container_status_last_terminated_reason{reason="OOMKilled", `+judged+`})`, w.loadEnd)
	if err != nil {
		return nil, err
	}
	oom := map[string]bool{}
	for _, k := range killed {
		oom[containerName(k.labels)] = k.points[0].Value > 0
	}
	var restarts []restart
	for _, s := range counts {
		if len(s.points) == 0 {
			continue
		}
		if n := int(s.points[len(s.points)-1].Value - s.points[0].Value); n > 0 {
			name := containerName(s.labels)
			restarts = append(restarts, restart{Container: name, Restarts: n, OOMKilled: oom[name]})
		}
	}
	created, err := p.query(ctx, `max by (namespace, pod) (kube_pod_created{`+judgedPods+`})`, w.loadEnd)
	if err != nil {
		return nil, err
	}
	for _, c := range created {
		if c.points[0].Value >= float64(w.runStart.Unix()) {
			restarts = append(restarts, restart{Container: c.labels["namespace"] + "/" + c.labels["pod"], Restarts: 1, Created: true})
		}
	}
	slices.SortFunc(restarts, func(a, b restart) int { return strings.Compare(a.Container, b.Container) })
	return restarts, nil
}

func containerName(labels map[string]string) string {
	return labels["namespace"] + "/" + labels["pod"] + "/" + labels["container"]
}

// highest is the highest sample of the series, 0 without one.
func highest(found []series) float64 {
	top := 0.0
	for _, s := range found {
		for _, p := range s.points {
			top = max(top, p.Value)
		}
	}
	return top
}
