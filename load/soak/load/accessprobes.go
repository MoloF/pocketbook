package load

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

const (
	// noisyBurst is how many requests the noisy player sends in a burst,
	// every noisyEvery: more than the limit of a second, so that some get
	// 429. noisyAtOnce of them run at a time: a client over its rate, not
	// one that opens thirty connections, which would take every connection
	// of BFF to Redis for that moment and say nothing of the limit.
	noisyBurst  = 30
	noisyAtOnce = 4
	noisyEvery  = 5 * time.Second
)

// probes are the answers of access the scenario has to get beside the bets:
// a request without a token gets 401, one of a role without the right 403,
// and the noisy player, who sends more than its limit in a second, 429. Any
// other answer to a probe is an error.
type probes struct {
	url    string
	client *http.Client
	realm  *realm
	// support is the user whose role may not read a balance; noisy the
	// player who sends its bursts.
	support, noisy string

	mu                               sync.Mutex
	unauthorized, forbidden, limited int
	errors                           int
	firstError                       string
	lastBurst                        time.Time
}

// tick sends one request without a token and two as the support user to
// player routes — the balance and the profile, which staff may not read —
// and a burst by the noisy player every noisyEvery, noisyAtOnce requests at
// a time.
func (p *probes) tick(ctx context.Context) {
	p.expect(ctx, "/balance", "", http.StatusUnauthorized, &p.unauthorized)
	p.expect(ctx, "/balance", p.support, http.StatusForbidden, &p.forbidden)
	p.expect(ctx, "/me", p.support, http.StatusForbidden, &p.forbidden)
	p.mu.Lock()
	burst := time.Since(p.lastBurst) >= noisyEvery
	if burst {
		p.lastBurst = time.Now()
	}
	p.mu.Unlock()
	if !burst {
		return
	}
	var group sync.WaitGroup
	turns := make(chan struct{}, noisyAtOnce)
	for range noisyBurst {
		turns <- struct{}{}
		group.Go(func() {
			defer func() { <-turns }()
			p.noisyRequest(ctx)
		})
	}
	group.Wait()
}

// noisyRequest is one request of the burst: over the limit it must get 429,
// under it 200.
func (p *probes) noisyRequest(ctx context.Context) {
	status, err := p.get(ctx, "/catalog/events", p.noisy)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		p.fail(fmt.Errorf("a request of the noisy player: %w", err))
	case status == http.StatusTooManyRequests:
		p.count(&p.limited)
	case status != http.StatusOK:
		p.fail(fmt.Errorf("a request of the noisy player: status %d, want 200 or 429", status))
	}
}

func (p *probes) expect(ctx context.Context, path, user string, want int, counter *int) {
	status, err := p.get(ctx, path, user)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		p.fail(err)
	case status != want:
		p.fail(fmt.Errorf("GET %s as %q: status %d, want %d", path, user, status, want))
	default:
		p.count(counter)
	}
}

func (p *probes) get(ctx context.Context, path, user string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+path, nil)
	if err != nil {
		return 0, err
	}
	if token := p.realm.accessToken(user); token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, harness.MaxAnswerBytes))
	_ = response.Body.Close()
	return response.StatusCode, nil
}

func (p *probes) count(counter *int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	*counter++
}

func (p *probes) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.errors++
	if p.firstError == "" {
		p.firstError = fmt.Sprintf("%s: access probe: %v", time.Now().UTC().Format("15:04:05.000"), err)
	}
}
