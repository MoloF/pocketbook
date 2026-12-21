package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// The namespaces and workloads a fault touches, and the holder of the
// relay's lease a fault writes in: a relay holds the lease under a random
// UUID of its own, so this one is no relay's.
const (
	operatorsNamespace = "operators"
	strimziOperator    = "deployment/strimzi-cluster-operator"
	scenarioHolder     = "ffffffff-0000-4000-8000-00000000f417"
	// killEvidence is how long after a kill a scenario looks for what the
	// kill had to provoke, the retries and redeliveries it sets off.
	killEvidence = 60 * time.Second
)

// standNamespaces are those whose pods must be ready before a fault and
// after the return.
var standNamespaces = []string{appNamespace, dataNamespace, operatorsNamespace}

// podsNotReady names the pods of the stand that are not ready; a pod of a
// Job that finished is none of them.
func (c cluster) podsNotReady(ctx context.Context) ([]string, error) {
	out, err := c.kubectlIn(ctx, appNamespace, nil, "get", "pods", "--all-namespaces", "--output=json")
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
			Status struct {
				Phase             string `json:"phase"`
				ContainerStatuses []struct {
					Ready bool `json:"ready"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(out), &list); err != nil {
		return nil, fmt.Errorf("read the pods: %w", err)
	}
	var notReady []string
	for _, pod := range list.Items {
		if !slices.Contains(standNamespaces, pod.Metadata.Namespace) || pod.Status.Phase == "Succeeded" {
			continue
		}
		ready := pod.Status.Phase == "Running" && len(pod.Status.ContainerStatuses) > 0
		for _, c := range pod.Status.ContainerStatuses {
			ready = ready && c.Ready
		}
		if !ready {
			notReady = append(notReady, pod.Metadata.Namespace+"/"+pod.Metadata.Name)
		}
	}
	return notReady, nil
}

// replicasOf reads how many replicas a Deployment of the stand's processes
// is set to.
func (c cluster) replicasOf(ctx context.Context, deployment string) (int, error) {
	out, err := c.kubectl(ctx, nil, "get", "deployment", deployment, "--output=jsonpath={.spec.replicas}")
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(out))
}

// scale sets the replicas of a Deployment and, back from 0, waits for its
// rollout.
func (c cluster) scale(ctx context.Context, namespace, deployment string, replicas int) error {
	if _, err := c.kubectlIn(ctx, namespace, nil, "scale", deployment, "--replicas="+strconv.Itoa(replicas)); err != nil {
		return err
	}
	if replicas == 0 {
		return nil
	}
	_, err := c.kubectlIn(ctx, namespace, nil, "rollout", "status", deployment, "--timeout=10m")
	return err
}

// runningPods names the running pods of a release of the stand's processes;
// a release with none is an error.
func (c cluster) runningPods(ctx context.Context, release string) ([]string, error) {
	out, err := c.kubectl(ctx, nil, "get", "pods", "--selector=app.kubernetes.io/name="+release,
		"--field-selector=status.phase=Running", "--output=jsonpath={.items[*].metadata.name}")
	if err != nil {
		return nil, err
	}
	pods := strings.Fields(out)
	if len(pods) == 0 {
		return nil, fmt.Errorf("%s has no running pod", release)
	}
	return pods, nil
}

// podOf names a running pod of a release of the stand's processes.
func (c cluster) podOf(ctx context.Context, release string) (string, error) {
	pods, err := c.runningPods(ctx, release)
	if err != nil {
		return "", err
	}
	return pods[0], nil
}

// kill deletes a pod at once, as a node that dies takes it: no signal and no
// grace.
func (c cluster) kill(ctx context.Context, pod string) error {
	_, err := c.kubectl(ctx, nil, "delete", "pod", pod, "--force", "--grace-period=0")
	return err
}

// psqlAsWallet runs SQL in the instance of PostgreSQL as wallet-service's
// role, over the socket of its pod, as make migrate writes the brands: the
// account of the stand only reads.
func (r runner) psqlAsWallet(ctx context.Context, sql string) (string, error) {
	dsn, err := url.Parse(r.cfg.postgresDSN)
	if err != nil {
		return "", fmt.Errorf("read STAND_POSTGRES_DSN: %w", err)
	}
	return r.cluster.kubectlIn(ctx, dataNamespace, nil, "exec", "svc/postgres", "--", "psql", "--set", "ON_ERROR_STOP=1", "--quiet",
		"--no-align", "--tuples-only", "--username", "postgres", "--dbname", strings.TrimPrefix(dsn.Path, "/"),
		"--command", "SET ROLE wallet", "--command", sql)
}

// faultConsumer runs wallet-service in two replicas and kills the one busiest
// settling, until a copy of a settlement reaches the inbox of the other or
// of the new pod.
func faultConsumer(ctx context.Context, s *scenarioRun) error {
	before, err := s.r.cluster.walletReplicas(ctx)
	if err != nil {
		return err
	}
	s.replicas = before
	s.event("wallet-service to 2 replicas")
	s.markFault()
	if err := applyWalletReplicas(ctx, s.r.cluster, s.r.cfg.terraform, s.r.cfg.workloadsLayer, 2); err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, s.r.cfg.postgresDSN)
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL as the account of the stand: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	for kill := 1; kill <= maxKills; kill++ {
		pod, err := s.r.waveOfSettlements(ctx, conn)
		if err != nil {
			return err
		}
		copies, err := s.r.inboxCopies(ctx)
		if err != nil {
			return err
		}
		s.event("kill %d: %s", kill, pod)
		if err := s.r.cluster.kill(ctx, pod); err != nil {
			return err
		}
		if s.r.waitForCopy(ctx, copies) {
			s.provoked()
			s.event("the inbox dropped a copy after kill %d", kill)
			return nil
		}
		if _, err := s.r.cluster.kubectl(ctx, nil, "rollout", "status", "deployment/wallet", "--timeout=5m"); err != nil {
			return err
		}
	}
	return nil
}

func undoConsumer(ctx context.Context, s *scenarioRun) error {
	s.event("wallet-service back to %d replicas", s.replicas)
	s.markReturned()
	return applyWalletReplicas(ctx, s.r.cluster, s.r.cfg.terraform, s.r.cfg.workloadsLayer, s.replicas)
}

// waveOfSettlements waits, up to a minute and a half, until wallet-service
// is in the middle of a wave of settlements, and names the pod of it that
// settles most: the results of a minute come together and wallet settles
// them in seconds, and it commits its offsets every second, so a kill then
// cuts a batch between its processing and its commit. The operations of the
// ledger are read past the last one seen every quarter of a second: their
// ids grow with time, and the read is a range of the primary key.
func (r runner) waveOfSettlements(ctx context.Context, conn *pgx.Conn) (string, error) {
	var last string
	if err := conn.QueryRow(ctx, `SELECT coalesce((SELECT id::text FROM wallet.ledger_tx ORDER BY id DESC LIMIT 1), '')`).Scan(&last); err != nil {
		return "", fmt.Errorf("read the last operation of the ledger: %w", err)
	}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		if !sleepCtx(ctx, 250*time.Millisecond) {
			return "", ctx.Err()
		}
		var settled int
		var newest string
		err := conn.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE kind = ANY($2)), coalesce(max(id::text), $1::text)
			FROM (SELECT id, kind FROM wallet.ledger_tx WHERE id > $1::text::uuid ORDER BY id LIMIT 5000) recent`, last, settlementKinds).Scan(&settled, &newest)
		if err != nil {
			return "", fmt.Errorf("read the operations of the ledger: %w", err)
		}
		last = newest
		if settled >= 10 {
			pods, err := r.cluster.runningPods(ctx, "wallet")
			if err != nil {
				return "", err
			}
			return busiestSettler(ctx, r.prom, pods)
		}
	}
	return "", fmt.Errorf("wallet-service settled no wave of bets in %s", 90*time.Second)
}

// settlementKinds are the operations of the ledger wallet-service writes as
// it consumes the results of settlement-service.
var settlementKinds = []string{"win", "loss", "void", "release", "resettlement"}

// busiestSettler names the pod of pods with the highest rate of settlement
// operations over the last minute: it holds the most partitions in flight,
// so a kill of it cuts the most. With no rate above zero for any of them,
// as before a new pod's second scrape, it is the first of pods.
func busiestSettler(ctx context.Context, p prometheus, pods []string) (string, error) {
	query := `sum by (pod) (rate(ledger_tx_total{namespace="` + appNamespace + `", kind=~"` + strings.Join(settlementKinds, "|") + `"}[1m]))`
	rates, err := p.query(ctx, query, time.Now())
	if err != nil {
		return "", err
	}
	busiest, top := pods[0], 0.0
	for _, s := range rates {
		if pod := s.labels["pod"]; slices.Contains(pods, pod) && s.points[0].Value > top {
			busiest, top = pod, s.points[0].Value
		}
	}
	return busiest, nil
}

// inboxCopies are the copies the inbox of wallet-settlement dropped, by pod.
func (r runner) inboxCopies(ctx context.Context) (map[string]float64, error) {
	found, err := r.prom.query(ctx, `inbox_duplicates_total{namespace="`+appNamespace+`", consumer="wallet-settlement"}`, time.Now())
	if err != nil {
		return nil, err
	}
	copies := map[string]float64{}
	for _, s := range found {
		copies[s.labels["pod"]] += s.points[0].Value
	}
	return copies, nil
}

// waitForCopy waits killEvidence for a pod, the survivor or the new one, to
// drop more copies than it had: the counter of the killed pod went with it.
func (r runner) waitForCopy(ctx context.Context, before map[string]float64) bool {
	deadline := time.Now().Add(killEvidence)
	for time.Now().Before(deadline) {
		if !sleepCtx(ctx, 5*time.Second) {
			return false
		}
		now, err := r.inboxCopies(ctx)
		if err != nil {
			continue
		}
		for pod, n := range now {
			if n > before[pod] {
				return true
			}
		}
	}
	return false
}

// faultRelay gives the lease of wallet-service's relay to another holder for
// longer than the fault: the relay waits for it and publishes nothing.
func faultRelay(ctx context.Context, s *scenarioRun) error {
	s.markFault()
	out, err := s.r.psqlAsWallet(ctx, "UPDATE wallet.outbox_relay_lease SET holder = '"+scenarioHolder+"', expires_at = now() + interval '1 hour' RETURNING name")
	if err != nil {
		return err
	}
	if strings.TrimSpace(out) == "" {
		return errNoLease
	}
	s.event("the relay's lease %s is held by %s", strings.TrimSpace(out), scenarioHolder)
	if !sleepCtx(ctx, s.def.Hold) {
		return ctx.Err()
	}
	return nil
}

func undoRelay(ctx context.Context, s *scenarioRun) error {
	_, err := s.r.psqlAsWallet(ctx, "UPDATE wallet.outbox_relay_lease SET expires_at = now() WHERE holder = '"+scenarioHolder+"'")
	return err
}

// faultKafka stops the Strimzi operator, which would make the broker anew,
// and deletes the broker's pod.
func faultKafka(ctx context.Context, s *scenarioRun) error {
	// Marked first: a scale that failed or was cut short may still have
	// stopped the operator, and only a marked fault is undone.
	s.markFault()
	s.event("the Strimzi operator to 0 replicas")
	if err := s.r.cluster.scale(ctx, operatorsNamespace, strimziOperator, 0); err != nil {
		return err
	}
	s.event("the broker's pod deleted")
	if _, err := s.r.cluster.kubectlIn(ctx, dataNamespace, nil, "delete", "pod", brokerPod, "--wait=true", "--timeout=3m"); err != nil {
		return err
	}
	if !sleepCtx(ctx, s.def.Hold-time.Since(s.result.Timeline.FaultStart)) {
		return ctx.Err()
	}
	return nil
}

// undoKafka starts the operator again, which makes the broker's pod on its
// volume, and waits for the broker.
func undoKafka(ctx context.Context, s *scenarioRun) error {
	if _, err := s.r.cluster.kubectlIn(ctx, operatorsNamespace, nil, "scale", strimziOperator, "--replicas=1"); err != nil {
		return err
	}
	s.markReturned()
	if _, err := s.r.cluster.kubectlIn(ctx, operatorsNamespace, nil, "rollout", "status", strimziOperator, "--timeout=10m"); err != nil {
		return err
	}
	deadline := time.Now().Add(10 * time.Minute)
	for {
		_, err := s.r.cluster.kubectlIn(ctx, dataNamespace, nil, "wait", "--for=condition=Ready", "pod/"+brokerPod, "--timeout=30s")
		if err == nil {
			s.event("the broker is ready")
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the broker is not ready 10 minutes after the operator came back: %w", err)
		}
		if !sleepCtx(ctx, 5*time.Second) {
			return ctx.Err()
		}
	}
}

// faultReplicas takes every replica of a Deployment away for the scenario's
// hold.
func faultReplicas(deployment string) func(context.Context, *scenarioRun) error {
	return func(ctx context.Context, s *scenarioRun) error {
		replicas, err := s.r.cluster.replicasOf(ctx, deployment)
		if err != nil {
			return err
		}
		s.replicas = replicas
		s.markFault()
		s.event("%s from %d to 0 replicas", deployment, replicas)
		if err := s.r.cluster.scale(ctx, appNamespace, "deployment/"+deployment, 0); err != nil {
			return err
		}
		if !sleepCtx(ctx, s.def.Hold) {
			return ctx.Err()
		}
		return nil
	}
}

func undoReplicas(deployment string) func(context.Context, *scenarioRun) error {
	return func(ctx context.Context, s *scenarioRun) error {
		s.event("%s back to %d replicas", deployment, s.replicas)
		if _, err := s.r.cluster.kubectl(ctx, nil, "scale", "deployment/"+deployment, "--replicas="+strconv.Itoa(s.replicas)); err != nil {
			return err
		}
		s.markReturned()
		_, err := s.r.cluster.kubectl(ctx, nil, "rollout", "status", "deployment/"+deployment, "--timeout=10m")
		return err
	}
}

// faultBFF kills BFF's pod in the flow of bets until a bet in flight at a
// kill gets its answer by a retry.
func faultBFF(ctx context.Context, s *scenarioRun) error {
	for kill := 1; kill <= maxKills; kill++ {
		pod, err := s.r.cluster.podOf(ctx, "bff")
		if err != nil {
			return err
		}
		s.markFault()
		killedAt := time.Now()
		s.event("kill %d: %s", kill, pod)
		if err := s.r.cluster.kill(ctx, pod); err != nil {
			return err
		}
		if _, err := s.r.cluster.kubectl(ctx, nil, "rollout", "status", "deployment/bff", "--timeout=5m"); err != nil {
			return err
		}
		if s.r.waitForRetryAnswer(ctx, s.job, killedAt, time.Now()) {
			s.provoked()
			s.event("a bet kill %d caught got its answer by a retry", kill)
			return nil
		}
	}
	return nil
}

func undoBFF(ctx context.Context, s *scenarioRun) error {
	_, err := s.r.cluster.kubectl(ctx, nil, "rollout", "status", "deployment/bff", "--timeout=5m")
	return err
}

// waitForRetryAnswer reads the log of the background for killEvidence for a
// bet the kill caught that got its answer by a retry.
func (r runner) waitForRetryAnswer(ctx context.Context, job string, killedAt, backAt time.Time) bool {
	deadline := time.Now().Add(killEvidence)
	for time.Now().Before(deadline) {
		if !sleepCtx(ctx, 5*time.Second) {
			return false
		}
		log, err := r.cluster.kubectl(ctx, nil, "logs", "job/"+job, "--container="+k6Container, "--since=3m")
		if err != nil {
			continue
		}
		var client clientLog
		for _, line := range strings.Split(log, "\n") {
			_, _ = client.add(line)
		}
		for _, bet := range client.Bets {
			if caughtBy(bet, killedAt, backAt) && bet.answeredByRetry() {
				return true
			}
		}
	}
	return false
}

// caughtBy tells whether a kill caught the first attempt of a bet: it was
// sent before the new pod was ready and its answer did not come before the
// kill. A bet takes a few milliseconds, so few are under way at the instant
// of a kill; those the kill catches are sent on the proxy's connections to
// the dead pod, or find no pod, until the new one is ready.
func caughtBy(bet logicalBet, killedAt, backAt time.Time) bool {
	first := bet.Attempts[0]
	return first.At.Before(backAt) && !first.At.Add(first.Took).Before(killedAt)
}
