package betting

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/pkg/idem"
	"github.com/MoloF/pocketbook/pkg/money"
)

// Config is what the rules of the bets are set by: the defaults of
// MEC-BET-PLACEMENT come from the configuration of the service.
type Config struct {
	// Currencies are the currencies the service takes; a request in
	// another one is refused before anything is read (DEC-100077).
	Currencies []string
	// StakeMin and StakeMax bound a stake, in the currency of the bet: the
	// same numbers in every currency.
	StakeMin money.Amount
	StakeMax money.Amount
	// Keys are the idempotency keys of PlaceBet: how long they live and how
	// long a request waits for another one with the same key.
	Keys idem.Config
	// Topics are where the events of the bets and of the balances go.
	Topics Topics
}

// Topics are the topics the module writes its events to.
type Topics struct {
	Bets   string
	Wallet string
}

// DefaultTopics returns the topics of the stand (MEC-KAFKA).
func DefaultTopics() Topics {
	return Topics{Bets: "bet.events", Wallet: "wallet.events"}
}

// Validate checks the rules a value has to hold beyond having the type of
// its field.
func (c Config) Validate() error {
	switch {
	case len(c.Currencies) == 0:
		return errors.New("currencies: at least one is needed")
	case slices.ContainsFunc(c.Currencies, func(currency string) bool {
		return currency == "" || len(currency) > maxCurrencyLength || !storable(currency)
	}):
		return fmt.Errorf("currencies: each is 1 to %d bytes of text", maxCurrencyLength)
	case c.StakeMin.Sign() <= 0:
		return errors.New("stake min: must be positive")
	case c.StakeMax.Cmp(c.StakeMin) < 0:
		return errors.New("stake max: must not be below the min")
	case c.Topics.Bets == "" || c.Topics.Wallet == "":
		return errors.New("topics: the topic of the bets and of the balances are needed")
	}
	return c.Keys.Validate()
}

// Server is the gRPC API of wallet-service, WalletService: the bets and the
// balances. Only the BFF calls it (MEC-ARCH-RULES).
type Server struct {
	walletv1.UnimplementedWalletServiceServer

	cfg Config
	// pool is the pool of the requests: the background of the service has
	// a pool of its own and never takes these connections.
	pool   *pgxpool.Pool
	keys   *idem.Keys
	line   *Line
	logger *slog.Logger

	// placed counts the bets placed and refused, by result: the code of a
	// refusal or "accepted". A repeat with a key does not count again.
	// MEC-OBSERVABILITY names it bets_total.
	placed *prometheus.CounterVec

	// afterWrite is called after every step of PlaceBet that writes, with
	// the name of the step. Nil in the service; a test cuts the transaction
	// there to see that nothing of it stays.
	afterWrite func(ctx context.Context, step string) error
}

// NewServer returns the API on the pool of the requests and the copy of the
// line.
func NewServer(cfg Config, pool *pgxpool.Pool, line *Line, logger *slog.Logger) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	keys, err := idem.New(cfg.Keys)
	if err != nil {
		return nil, err
	}
	return &Server{
		cfg:    cfg,
		pool:   pool,
		keys:   keys,
		line:   line,
		logger: logger,
		placed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bets_total",
			Help: "Bets placed, by result: accepted, or the code of the refusal. A repeat of a request is not counted again.",
		}, []string{"result"}),
	}, nil
}

// Collectors returns the metrics of the API, for Telemetry.Register.
func (s *Server) Collectors() []prometheus.Collector {
	return []prometheus.Collector{s.placed}
}

// step calls afterWrite when a test has set it.
func (s *Server) step(ctx context.Context, name string) error {
	if s.afterWrite == nil {
		return nil
	}
	return s.afterWrite(ctx, name)
}

// invalid is the answer to a request that cannot be read.
func invalid(format string, args ...any) error {
	return status.Errorf(codes.InvalidArgument, format, args...)
}

// internal is the answer to a request that failed on the side of the
// service. The cause is logged and not sent: an error of the database may
// name what the client has no business to know. A request whose context
// ended, by its deadline or by its caller, failed for that and gets the
// code of it, without a line.
func (s *Server) internal(ctx context.Context, method string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	s.logger.ErrorContext(ctx, "request failed", "method", method, "error", err.Error())
	return status.Error(codes.Internal, "the request failed, try again")
}

// parsePlayer reads the brand and the player every request names.
func parsePlayer(brand, player string) (brandID, playerID uuid.UUID, err error) {
	if brandID, err = parseID("brand_id", brand); err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	if playerID, err = parseID("player_id", player); err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return brandID, playerID, nil
}

// parseID reads an identifier: a UUID that is not the zero one.
func parseID(field, value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, invalid("%s %q is not a UUID", field, value)
	}
	return id, nil
}

// parseCurrency reads a currency the service takes.
func (s *Server) parseCurrency(currency string) (string, error) {
	if !slices.Contains(s.cfg.Currencies, currency) {
		return "", invalid("currency %q is not one of %s", currency, strings.Join(s.cfg.Currencies, ", "))
	}
	return currency, nil
}

// parseKey reads an idempotency key of a client.
func parseKey(key string) (string, error) {
	if key == "" || len(key) > maxClientKeyLength || !storable(key) {
		return "", invalid("idempotency_key must be 1 to %d bytes of text", maxClientKeyLength)
	}
	return key, nil
}

// maxClientKeyLength is the longest idempotency key a client may send, in
// bytes: what the keys of the API and bet.bets take.
const maxClientKeyLength = 255

// storable reports whether PostgreSQL takes the string as text: valid UTF-8
// without a zero byte.
func storable(s string) bool {
	return utf8.ValidString(s) && !strings.Contains(s, "\x00")
}
