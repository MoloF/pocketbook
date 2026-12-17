package verdict

import (
	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/profile"
)

// site adds the checks for the site and the web-proxy in front of it.
func (l *checklist) site(b profile.Budgets, s *measure.SiteOutcome) {
	if s == nil {
		return
	}
	l.atMost("site TTFB p50", "ms", s.TTFBMs.P50, b.SiteTTFBP50Ms)
	l.atMost("site TTFB p95", "ms", s.TTFBMs.P95, b.SiteTTFBP95Ms)
	l.atMost("site TTFB p99", "ms", s.TTFBMs.P99, b.SiteTTFBP99Ms)
	l.atMost("site 5xx share", "share", s.ServerErrorShare, b.SiteServerErrorShare)
	l.memory("site ", s.MemoryOutcome, b.SiteMemorySlopeMiBPerMin, b.SiteMemoryPeakMiB, nil)
	l.siteHeap(b, s)
	l.atMost("site event loop delay p99", "ms", s.LoopDelayP99Ms, b.SiteLoopDelayP99Ms)
	l.atMost("site event loop delay worst", "ms", s.LoopDelayWorstMs, b.SiteLoopDelayWorstMs)
	l.atMost("site watchdog stalls", "stalls", s.WatchdogStalls, b.SiteWatchdogStalls)
	l.atMost("web-proxy memory slope", "MiB/min", s.ProxyMemorySlopeMiBPerMin, b.ProxyMemorySlopeMiBPerMin)
}

// siteHeap judges the heap of the site on its live heap, read after the
// major GCs. Too few readings and the slope says nothing, so the readings
// are a check of their own and the slope is left out.
func (l *checklist) siteHeap(b profile.Budgets, s *measure.SiteOutcome) {
	if b.SiteHeapSlopeMiBPerMin == nil {
		return
	}
	enough := s.LiveHeapReadings >= measure.MinLiveHeapReadings
	l.checks = append(l.checks, Check{
		Name: "site live heap readings", Unit: "readings", Value: float64(s.LiveHeapReadings), Budget: measure.MinLiveHeapReadings,
		AtLeast: true, Pass: enough,
	})
	if !enough {
		return
	}
	l.atMost("site heap slope", "MiB/min", s.HeapSlopeMiBPerMin, b.SiteHeapSlopeMiBPerMin)
}
