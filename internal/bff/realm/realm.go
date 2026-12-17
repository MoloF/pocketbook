// Package realm is BFF's client of Keycloak. Through the admin API it makes
// and removes the players' logins and checks that a brand has its
// organization; through the token and logout endpoints it signs players in,
// renews and ends sessions, and trades the staff's sign-in codes; and it
// keeps the realm's signing keys in memory. It is an adapter: it speaks
// Keycloak's HTTP and turns its answers into tokens and errors, and never
// decides who may do what.
//
// The realm's clients and their rights are written in MEC-BFF and MEC-PII.
package realm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Config names the realm's endpoints and BFF's three clients there.
type Config struct {
	// AdminURL is the realm's admin API; TokenURL and LogoutURL its
	// OpenID Connect endpoints.
	AdminURL, TokenURL, LogoutURL string
	// AdminClient is the service account that keeps the players' logins.
	AdminClient, AdminSecret string
	// SigninClient signs players in by password and renews their tokens.
	SigninClient, SigninSecret string
	// StaffClient trades the staff's sign-in codes, sent back to
	// StaffRedirect.
	StaffClient, StaffSecret, StaffRedirect string
	// Timeout bounds each call, the wait for a connection included.
	Timeout time.Duration
}

// Tokens are what the realm grants a player or a member of the staff: a
// short access token and a long refresh token, with their lifetimes in
// seconds. POST /signin answers them with the same JSON names.
type Tokens struct {
	AccessToken      string `json:"access_token"`
	TokenType        string `json:"token_type"`
	ExpiresIn        int    `json:"expires_in"`
	RefreshToken     string `json:"refresh_token"`
	RefreshExpiresIn int    `json:"refresh_expires_in"`
}

var (
	// ErrWrongCredentials is the realm's invalid_grant: a wrong password, no
	// such login, or a refresh token or code it does not take.
	ErrWrongCredentials = errors.New("the realm refused the credentials")
	// ErrClientRefused is the realm's invalid_client or unauthorized_client:
	// BFF's secret or settings are wrong. It is never a player's wrong
	// password.
	ErrClientRefused = errors.New("the realm refused the client of BFF")
	// ErrNoIDToken is an answer to a staff code that carries tokens and no
	// ID token: the staff client does not ask for the scope openid, a fault
	// of the realm's setup.
	ErrNoIDToken = errors.New("the realm gave no id_token")
)

// maxAnswerBytes bounds what BFF reads of an answer of Keycloak.
const maxAnswerBytes = 64 << 10

// connectionWaitBuckets reach past the default call timeout, 750 ms: a call
// never waits longer than its deadline.
var connectionWaitBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5}

// Client calls the realm over at most two connections, each call within
// Config.Timeout. A call of the admin API first asks for a service account
// token: sign-ups and erasures are rare, and a token kept between them
// would be one more secret in memory.
type Client struct {
	cfg    Config
	client *http.Client
	// connectionWaits times each call's wait for a connection, which shares
	// the call's deadline with Keycloak's answer.
	connectionWaits prometheus.Histogram
}

// New returns a client of the realm. Nothing connects yet.
func New(cfg Config) *Client {
	cfg.AdminURL = strings.TrimSuffix(cfg.AdminURL, "/")
	return &Client{
		cfg: cfg,
		client: &http.Client{Transport: &http.Transport{
			MaxConnsPerHost:     2,
			MaxIdleConnsPerHost: 2,
			IdleConnTimeout:     time.Minute,
		}},
		connectionWaits: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "bff_keycloak_connection_wait_seconds",
			Help: "How long a call to Keycloak waited for a connection: an idle one, a free one of the two, or a new one dialled. " +
				"A call that never got one counts until it gave up.",
			Buckets: connectionWaitBuckets,
		}),
	}
}

// Collectors are the client's metrics.
func (c *Client) Collectors() []prometheus.Collector {
	return []prometheus.Collector{c.connectionWaits}
}

// Close closes the idle connections.
func (c *Client) Close() {
	c.client.CloseIdleConnections()
}

// post sends a form to the realm's token or logout endpoint. The transport's
// error names the URL, never the form, which holds a secret, a password or
// a token.
func (c *Client) post(ctx context.Context, target string, form url.Values) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, answer, _, err := c.send(request)
	return status, answer, err
}

// admin sends one call of the admin API, with a JSON body when one is given,
// and returns its status, body and Location.
func (c *Client) admin(ctx context.Context, token, method, target string, body []byte) (int, []byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return 0, nil, "", err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	return c.send(request)
}

// send sends the request and reads its answer. A call that runs out of its
// deadline fails alike whether Keycloak was slow or both connections were
// busy, so the wait for a connection is timed apart.
func (c *Client) send(request *http.Request) (int, []byte, string, error) {
	wait := &connectionWait{observer: c.connectionWaits}
	request = request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{
		GetConn: func(string) { wait.begin() },
		GotConn: func(httptrace.GotConnInfo) { wait.end() },
	}))
	response, err := c.client.Do(request)
	// A call that got no connection waited until it gave up.
	wait.end()
	if err != nil {
		return 0, nil, "", err
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return 0, nil, "", err
	}
	return response.StatusCode, answer, response.Header.Get("Location"), nil
}

// connectionWait times one call's wait for a connection, from the
// transport's first GetConn to GotConn or the call's end, whichever comes
// first. The trace may call it from other goroutines, and after the call.
type connectionWait struct {
	observer prometheus.Observer
	began    atomic.Int64
	once     sync.Once
}

func (w *connectionWait) begin() {
	w.began.CompareAndSwap(0, time.Now().UnixNano())
}

func (w *connectionWait) end() {
	began := w.began.Load()
	if began == 0 {
		return
	}
	w.once.Do(func() { w.observer.Observe(time.Since(time.Unix(0, began)).Seconds()) })
}
