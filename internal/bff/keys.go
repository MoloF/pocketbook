package bff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/MoloF/pocketbook/pkg/obs"
)

// watchdogJWKS is the name the reads of the keys are watched under.
const watchdogJWKS = "jwks-refresh"

// maxJWKSBytes bounds the answer of Keycloak: a realm has a few keys, a few
// kilobytes.
const maxJWKSBytes = 1 << 20

// errUnknownKey is the answer for a token signed with a key BFF does not
// hold. Such a token is refused: BFF does not ask Keycloak for the key on
// the way of the request (MEC-BFF).
var errUnknownKey = errors.New("the token is signed with a key that is not known")

// keySet holds the public keys of the realm in memory and checks the
// signature of a token with them. It is the oidc.KeySet of the verifier.
// The keys are read at the start and then by Run, every interval; a token
// signed with a key that came after the last read is refused until the next
// one.
type keySet struct {
	url     string
	client  *http.Client
	timeout time.Duration
	keys    atomic.Pointer[jose.JSONWebKeySet]

	loaded   prometheus.Gauge
	failures prometheus.Counter
}

// newKeySet returns a key set that reads the keys from url, each read within
// timeout. It holds no key until Refresh succeeds.
func newKeySet(url string, timeout time.Duration) *keySet {
	return &keySet{
		url:     url,
		client:  &http.Client{Timeout: timeout},
		timeout: timeout,
		loaded: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "bff_jwks_loaded_timestamp_seconds",
			Help: "When the keys of the realm were last read, as a Unix time.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_jwks_refresh_failures_total",
			Help: "Reads of the keys of the realm that failed; the keys read before stay in use.",
		}),
	}
}

func (k *keySet) collectors() []prometheus.Collector {
	return []prometheus.Collector{k.loaded, k.failures}
}

// Refresh reads the keys and puts them in place of the ones held. On an
// error the keys held stay.
func (k *keySet) Refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, k.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, k.url, nil)
	if err != nil {
		return fmt.Errorf("read the keys of the realm: %w", err)
	}
	response, err := k.client.Do(request)
	if err != nil {
		return fmt.Errorf("read the keys of the realm: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("read the keys of the realm: status %d", response.StatusCode)
	}
	var set jose.JSONWebKeySet
	if err := json.NewDecoder(io.LimitReader(response.Body, maxJWKSBytes)).Decode(&set); err != nil {
		return fmt.Errorf("read the keys of the realm: %w", err)
	}
	if len(set.Keys) == 0 {
		return errors.New("read the keys of the realm: the realm has none")
	}
	k.keys.Store(&set)
	k.loaded.SetToCurrentTime()
	return nil
}

// Run reads the keys again every interval until ctx is cancelled. A read
// that fails is counted and logged, and the keys held stay in use.
func (k *keySet) Run(ctx context.Context, interval time.Duration, logger *slog.Logger, watchdog *obs.Watchdog) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		end := watchdog.Begin(watchdogJWKS, k.timeout)
		err := k.Refresh(ctx)
		end()
		if err != nil && ctx.Err() == nil {
			k.failures.Inc()
			logger.Warn("the keys of the realm are not read again, the ones held stay", "error", err.Error())
		}
	}
}

// VerifySignature returns the payload of the token when it is signed with a
// key the set holds, by the one algorithm the realm signs with.
func (k *keySet) VerifySignature(_ context.Context, token string) ([]byte, error) {
	signed, err := jose.ParseSignedCompact(token, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil {
		return nil, err
	}
	if len(signed.Signatures) != 1 {
		return nil, errors.New("the token has not exactly one signature")
	}
	set := k.keys.Load()
	if set == nil {
		return nil, errUnknownKey
	}
	// A realm may publish a key for encryption under the same kid as one
	// for signatures: only a key for signatures, or one that names no use,
	// checks a signature.
	for _, key := range set.Key(signed.Signatures[0].Header.KeyID) {
		if key.Use == "sig" || key.Use == "" {
			return signed.Verify(key)
		}
	}
	return nil, errUnknownKey
}
