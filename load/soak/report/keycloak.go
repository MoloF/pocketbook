package report

import (
	"fmt"
	"strings"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// keycloakSection writes what Keycloak's container and BFF's Keycloak calls
// came to. Nothing here is judged.
func keycloakSection(b *strings.Builder, k *measure.KeycloakOutcome, bff *measure.BFFOutcome) {
	if k == nil {
		return
	}
	b.WriteString("\n## Keycloak, not judged\n\n")
	tableHead(b, "What", "Value")
	fmt.Fprintf(b, "| Container readings; failed: docker stats, metrics | %d; %d, %d |\n", k.Readings, k.StatsFailures, k.MetricsFailures)
	if k.Readings > 0 {
		fmt.Fprintf(b, "| CPU, %% of one CPU: p50 / p95 / peak; the peak's second into the load | %s / %s / %s; %s |\n",
			measure.Format(k.CPUPercentP50), measure.Format(k.CPUPercentP95), measure.Format(k.CPUPercentPeak), measure.Format(k.CPUPeakAtS))
		fmt.Fprintf(b, "| Container memory: first, last, peak, MiB | %s, %s, %s |\n",
			measure.Format(k.MemoryFirstMiB), measure.Format(k.MemoryLastMiB), measure.Format(k.MemoryPeakMiB))
	}
	if gc := k.GC; gc != nil {
		fmt.Fprintf(b, "| JVM collector pauses over the load: count, s in all, longest s | %s, %s, %s |\n",
			measure.Format(gc.Count), measure.Format(gc.Seconds), measure.Format(gc.LongestSeconds))
	}
	if k.FirstFailure != "" {
		fmt.Fprintf(b, "| First failed reading | %s |\n", k.FirstFailure)
	}
	if bff != nil {
		fmt.Fprintf(b, "| BFF's Keycloak calls over the load; connection wait p99 / worst, ms, at most | %s; %s / %s |\n",
			measure.Format(bff.KeycloakWaits), measure.Format(bff.KeycloakWaitP99Ms), measure.Format(bff.KeycloakWaitWorstMs))
		fmt.Fprintf(b, "| Token-free requests BFF refused at once over the load, BFF_OPEN_MAX_IN_FLIGHT full | %s |\n", measure.Format(bff.OpenOverloaded))
	}
	b.WriteString("\nKeycloak signs the players in and renews their tokens for BFF. Every 5 s\n")
	b.WriteString("the harness reads Keycloak's container by docker stats, and the JVM's\n")
	b.WriteString("collector pauses from /metrics on Keycloak's management port; the longest\n")
	b.WriteString("pause is the greatest jvm_gc_pause_seconds_max a reading saw. BFF answers\n")
	b.WriteString("503 to a sign-in or a renewal when its Keycloak call does not fit\n")
	b.WriteString("BFF_KEYCLOAK_TIMEOUT, the wait for one of its two connections included, or\n")
	b.WriteString("when its limit on token-free routes is full. The connection wait comes from\n")
	b.WriteString("BFF's histogram, bff_keycloak_connection_wait_seconds: a wait near the\n")
	b.WriteString("timeout means the calls queued for the two connections, short waits beside\n")
	b.WriteString("failed calls mean Keycloak itself was slow.\n")
}
