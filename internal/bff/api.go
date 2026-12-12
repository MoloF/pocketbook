package bff

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/MoloF/pocketbook/pkg/obs"
	"github.com/MoloF/pocketbook/pkg/ticket"
)

// watchdogRequest is the name the requests are watched under.
const watchdogRequest = "request"

// api is the REST API of BFF: it checks who asks and whether it may, and
// passes the request on to the service that answers it. It holds no
// business rule and no money (MEC-BFF).
type api struct {
	cfg      Config
	auth     *authenticator
	limiter  *rateLimiter
	catalog  *catalogReader
	wallet   wallet
	tickets  *ticket.Signer
	now      func() time.Time
	logger   *slog.Logger
	watchdog *obs.Watchdog

	// inFlight holds a token for every request being served.
	inFlight   chan struct{}
	overloaded prometheus.Counter
}

// newAPI returns the API over its dependencies: the client of
// wallet-service, the Redis of the catalog and of the counters, the keys of
// the realm and the signer of the tickets. now is the clock of the tokens,
// of the counters and of the tickets.
func newAPI(cfg Config, w wallet, client *redis.Client, keys oidc.KeySet, tickets *ticket.Signer, now func() time.Time, logger *slog.Logger, watchdog *obs.Watchdog) *api {
	return &api{
		cfg:      cfg,
		auth:     newAuthenticator(cfg.Issuer, cfg.Audience, keys, now),
		limiter:  newRateLimiter(client, cfg.RedisTimeout, cfg.RateLimitPerSecond, now, logger),
		catalog:  &catalogReader{client: client, timeout: cfg.RedisTimeout},
		wallet:   w,
		tickets:  tickets,
		now:      now,
		logger:   logger,
		watchdog: watchdog,
		inFlight: make(chan struct{}, cfg.MaxInFlight),
		overloaded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "bff_requests_overloaded_total",
			Help: "Requests answered 503 at once: BFF was serving BFF_MAX_IN_FLIGHT requests already.",
		}),
	}
}

func (a *api) collectors() []prometheus.Collector {
	return append(a.limiter.collectors(), a.overloaded)
}

// handler serves a request of a caller that may do its operation.
type handler func(w http.ResponseWriter, r *http.Request, who identity)

// routes returns the API: the routes of RM-0007 and the void of RM-0009
// behind the limit of requests in flight. A path that is no route gets 404
// from the mux.
func (a *api) routes(telemetry *obs.Telemetry) http.Handler {
	mux := http.NewServeMux()
	route := func(pattern string, op operation, h handler) {
		mux.Handle(pattern, newTrace(telemetry.Middleware(pattern, a.guard(op, h))))
	}
	route("GET /catalog/events", opReadCatalog, a.listEvents)
	route("GET /catalog/events/{id}", opReadCatalog, a.getEvent)
	route("POST /bets", opPlaceBet, a.placeBet)
	route("GET /bets", opReadBets, a.listBets)
	route("GET /bets/{id}", opReadBets, a.getBet)
	route("GET /balance", opReadBalance, a.getBalance)
	if a.cfg.Profile == profileDev {
		route("POST /deposits", opDeposit, a.deposit)
	}
	route("POST /realtime/ticket", opIssueTicket, a.issueTicket)
	route("POST /admin/bets/{id}/void", opVoidBet, a.voidBet)
	return a.limitInFlight(mux)
}

// newTrace makes every request the start of a trace of its own. BFF faces
// the clients, and a trace a client names in traceparent would let it
// choose the trace_id of BFF and of the services behind it, and pick the
// traces the Collector keeps. The middleware of pkg/obs continues such a
// header, as a service inside the stand must.
func newTrace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("traceparent")
		r.Header.Del("tracestate")
		next.ServeHTTP(w, r)
	})
}

// limitInFlight answers 503 at once to a request above MaxInFlight: a burst
// is refused before it takes memory and goroutines, not queued.
func (a *api) limitInFlight(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case a.inFlight <- struct{}{}:
		default:
			a.overloaded.Inc()
			writeProblem(w, http.StatusServiceUnavailable, codeOverloaded, "too many requests at once, try again")
			return
		}
		defer func() { <-a.inFlight }()
		next.ServeHTTP(w, r)
	})
}

// answerMargin is what a request keeps of WriteTimeout to write its answer
// in: the limit in Redis and the call of the wallet run under the deadline
// WriteTimeout - answerMargin, and the body is read within ReadTimeout,
// which Config.Validate holds shorter than that deadline. net/http
// counts WriteTimeout from the end of the headers and cuts off an answer
// written after it, so a call that ended with 504 just then would reach the
// client as a broken connection.
const answerMargin = 500 * time.Millisecond

// guard runs the checks of every route, in the order of MEC-BFF: a request
// without a valid token gets 401, one whose caller may not do the operation
// 403, one above the limit of its player 429. Only then does the handler
// run. A request has WriteTimeout - answerMargin to be served in, under the
// watchdog, and its body is bounded by MaxBodyBytes.
func (a *api) guard(op operation, h handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		end := a.watchdog.Begin(watchdogRequest, a.cfg.WriteTimeout)
		defer end()
		ctx, cancel := context.WithTimeout(r.Context(), a.cfg.WriteTimeout-answerMargin)
		defer cancel()
		r = r.WithContext(ctx)
		r.Body = http.MaxBytesReader(w, r.Body, a.cfg.MaxBodyBytes)

		who, err := a.auth.authenticate(ctx, r)
		if err != nil {
			// The reason stays here: it may quote the token, and the client
			// learns nothing it could use.
			writeProblem(w, http.StatusUnauthorized, codeUnauthenticated, "a valid bearer token is required")
			return
		}
		if !allowed(who, op) {
			writeProblem(w, http.StatusForbidden, codeForbidden, "the token does not allow this operation")
			return
		}
		if !a.limiter.allow(ctx, who.playerID) {
			writeProblem(w, http.StatusTooManyRequests, codeRateLimited, "too many requests this second, slow down")
			return
		}
		h(w, r, who)
	})
}

// isTooLarge tells the error of a body above MaxBodyBytes.
func isTooLarge(err error) bool {
	var tooLarge *http.MaxBytesError
	return errors.As(err, &tooLarge)
}
