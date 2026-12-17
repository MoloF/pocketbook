package player

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	playerv1 "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	"github.com/MoloF/pocketbook/internal/player/playerdb"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/outbox"
	"github.com/MoloF/pocketbook/pkg/pii"
)

// The limits of the personal fields, in bytes, and of a currency. The
// columns hold the ciphertexts of exactly these (migrations/).
const (
	maxNameBytes      = 200
	maxEmailBytes     = 254
	maxDocumentBytes  = 64
	maxCurrencyLength = 8
	// maxIdempotencyKeyBytes bounds the Idempotency-Key of a sign-up.
	maxIdempotencyKeyBytes = 128
	// defaultSignupTTL is how long an unfinished registration holds its
	// email (PR-100308); PLAYER_SIGNUP_TTL sets it.
	defaultSignupTTL = 24 * time.Hour
)

// The names a field is sealed under: they bind a ciphertext to its column.
const (
	fieldFullName = "full_name"
	fieldEmail    = "email"
	fieldDocument = "document_number"
)

// The statuses as the table keeps them; the list is here, the column is
// text (MEC-SERVICES).
const (
	statusActive  = "active"
	statusBlocked = "blocked"
	kycSubmitted  = "submitted"
)

// The reasons of a refusal, in the ErrorInfo of its status: BFF tells two
// refusals of one code apart by them (MEC-CONTRACTS).
const (
	// ReasonPlayerExists: Register for a player that is registered.
	ReasonPlayerExists = "PLAYER_EXISTS"
	// ReasonEmailTaken: Register with an email another player of the brand
	// has.
	ReasonEmailTaken = "EMAIL_TAKEN"
	// ReasonPlayerErased: Register for a player that was erased.
	ReasonPlayerErased = "PLAYER_ERASED"
	// errorDomain is the domain of the ErrorInfo.
	errorDomain = "player.pocketbook"
)

// The reader of the personal data in the journal: the player reads its own
// profile, through BFF (DEC-100142), and a member of staff finds a player
// by its email (DEC-100169).
const (
	actorRolePlayer    = "player"
	purposeSelfView    = "self_view"
	purposeStaffSearch = "staff_search"
	// maxActorBytes bounds the subject of a member of staff in the journal.
	maxActorBytes = 255
)

// staffRoles are the roles of the staff a search may name; root is the
// staff of every brand.
var staffRoles = []string{"support", "finance", "admin", "root"}

// indexConstraint is the unique index of the email in a brand.
const indexConstraint = "player_index_brand_email_unique"

// Service is PlayerService: every method is one transaction of its own,
// with its event in the outbox when it changes what other services know of
// the player. The fields are sealed before a connection is taken, and opened
// after it is given back.
type Service struct {
	playerv1.UnimplementedPlayerServiceServer

	pool       *pgxpool.Pool
	keys       *pii.Keys
	topic      string
	currencies []string
	// turns are the calls that may work on the database at once: one
	// connection of the pool each. A call above them waits here, within its
	// deadline, and not in the pool.
	turns chan struct{}
	// signupTTL is how long an unfinished registration holds its email.
	signupTTL time.Duration

	// open opens a sealed field: pii.Open, which a test wraps to count the
	// decryptions.
	open func(dataKey []byte, playerID, field string, sealed []byte) ([]byte, error)
	// beforeAudit runs in GetProfile just before its row of the journal is
	// written, nil but in a test that makes that write fail.
	beforeAudit func(ctx context.Context) error
}

// NewService returns the service over the pool of the service. maxInFlight
// is how many calls work on the database at once.
func NewService(pool *pgxpool.Pool, keys *pii.Keys, topic string, currencies []string, maxInFlight int) *Service {
	return &Service{
		pool:       pool,
		keys:       keys,
		topic:      topic,
		currencies: currencies,
		turns:      make(chan struct{}, maxInFlight),
		signupTTL:  defaultSignupTTL,
		open:       pii.Open,
	}
}

// turn waits for a turn on the database; the returned function gives it
// back.
func (s *Service) turn(ctx context.Context) (func(), error) {
	select {
	case s.turns <- struct{}{}:
		return func() { <-s.turns }, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// Register makes the player active at version 1, with its name and email
// sealed by a new data key, the blind index of the email and PlayerUpdated in
// the outbox. Its registration is unfinished until FinishRegistration: BFF
// makes the login of the player in between (PR-100308), and until then the
// player cannot be found by its email. The answer is the profile as written:
// nothing is decrypted.
//
// The email of the brand decides what else a call does:
//   - held by an unfinished registration with the same idempotency_key: the
//     call is a repeat of the sign-up that made it, and answers its profile,
//     read with its row in the journal, for BFF to make the login of that
//     player_id;
//   - held by an unfinished registration of another key that has outlived
//     signupTTL: that player is erased as DELETE /me erases it, and the email
//     is registered anew;
//   - held otherwise: ALREADY_EXISTS EMAIL_TAKEN.
//
// A player_id that is registered gets ALREADY_EXISTS PLAYER_EXISTS, an
// erased one FAILED_PRECONDITION PLAYER_ERASED.
func (s *Service) Register(ctx context.Context, req *playerv1.RegisterRequest) (*playerv1.RegisterResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	fullName, email := pii.String(req.GetFullName()), pii.String(strings.TrimSpace(req.GetEmail()))
	if err := checkName(fullName); err != nil {
		return nil, err
	}
	if err := checkEmail(email); err != nil {
		return nil, err
	}
	currency := req.GetCurrency()
	if !slices.Contains(s.currencies, currency) {
		return nil, status.Error(codes.InvalidArgument, "currency: not a currency the service takes")
	}
	key := req.GetIdempotencyKey()
	if key == "" || len(key) > maxIdempotencyKeyBytes {
		return nil, status.Errorf(codes.InvalidArgument, "idempotency_key: must be 1 to %d bytes", maxIdempotencyKeyBytes)
	}
	keyHash := sha256.Sum256([]byte(key))

	// Everything personal is sealed here, before a connection is taken.
	player := playerID.String()
	dataKey, err := pii.NewDataKey()
	if err != nil {
		return nil, internal(err)
	}
	wrapped, err := s.keys.Wrap(player, dataKey)
	if err != nil {
		return nil, internal(err)
	}
	sealedName, err := pii.Seal(dataKey, player, fieldFullName, []byte(fullName.Reveal()))
	if err != nil {
		return nil, internal(err)
	}
	sealedEmail, err := pii.Seal(dataKey, player, fieldEmail, []byte(email.Reveal()))
	if err != nil {
		return nil, internal(err)
	}
	index := s.keys.BlindIndex(brandID.String(), email.Reveal())

	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	// repeated is the player of the unfinished registration this call
	// repeats, stored its sealed profile and login the link to its user, if
	// one was recorded.
	var repeated uuid.UUID
	var stored playerdb.GetProfileRow
	var login *playerv1.Login
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := playerdb.New()
		holder, err := q.LockEmailHolder(ctx, tx, playerdb.LockEmailHolderParams{
			BrandID: brandID, EmailHmac: index, TtlSeconds: s.signupTTL.Seconds(),
		})
		switch {
		case errors.Is(err, pgx.ErrNoRows):
		case err != nil:
			return err
		case !holder.Finished && subtle.ConstantTimeCompare(holder.SignupKeyHash, keyHash[:]) == 1:
			repeated = holder.PlayerID
			if login, err = loginOf(ctx, q, tx, repeated, brandID); err != nil {
				return err
			}
			if stored, err = q.GetProfile(ctx, tx, playerdb.GetProfileParams{PlayerID: repeated, BrandID: brandID}); err != nil {
				return err
			}
			return q.InsertAudit(ctx, tx, playerdb.InsertAuditParams{
				PlayerID: repeated, ActorID: repeated.String(), ActorRole: actorRolePlayer, Purpose: purposeSelfView, TraceID: traceID(ctx),
			})
		case !holder.Finished && holder.Expired:
			if err := s.eraseLive(ctx, tx, q, brandID, holder.PlayerID); err != nil {
				return err
			}
		default:
			return refusal(codes.AlreadyExists, ReasonEmailTaken, "another player of the brand has this email")
		}
		inserted, err := q.InsertPlayer(ctx, tx, playerdb.InsertPlayerParams{
			PlayerID: playerID, BrandID: brandID, Currency: currency, FullName: sealedName, Email: sealedEmail, SignupKeyHash: keyHash[:],
		})
		if err != nil {
			return err
		}
		if inserted == 0 {
			state, err := q.GetPlayerState(ctx, tx, playerID)
			if err != nil {
				return err
			}
			if state.ErasedAt != nil {
				return refusal(codes.FailedPrecondition, ReasonPlayerErased, "the player was erased")
			}
			return refusal(codes.AlreadyExists, ReasonPlayerExists, "the player is registered")
		}
		if err := q.InsertKey(ctx, tx, playerdb.InsertKeyParams{PlayerID: playerID, Wrapped: wrapped}); err != nil {
			return err
		}
		err = q.InsertIndex(ctx, tx, playerdb.InsertIndexParams{PlayerID: playerID, BrandID: brandID, EmailHmac: index})
		if isViolationOf(err, indexConstraint) {
			return refusal(codes.AlreadyExists, ReasonEmailTaken, "another player of the brand has this email")
		}
		if err != nil {
			return err
		}
		return s.publish(ctx, tx, brandID, playerID, 1, statusActive, currency, "", false)
	})
	if err != nil {
		return nil, answer(err)
	}
	if repeated != uuid.Nil {
		profile, err := s.profileOf(repeated, stored)
		if err != nil {
			return nil, err
		}
		return &playerv1.RegisterResponse{Profile: profile, Login: login}, nil
	}
	return &playerv1.RegisterResponse{Profile: &playerv1.Profile{
		PlayerId:  player,
		FullName:  fullName.Reveal(),
		Email:     email.Reveal(),
		Status:    playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE,
		Currency:  currency,
		Limits:    &playerv1.Limits{},
		KycStatus: playerv1.KycStatus_KYC_STATUS_NOT_SUBMITTED,
	}}, nil
}

// maxLoginBytes is the longest issuer and id of a user the table of links
// takes.
const maxLoginBytes = 255

// RecordLogin links a live player of the brand to its user in the identity
// provider, which BFF has just made: a repeat of the sign-up and DELETE /me
// reach the user by it, without a search of the realm. Another link of the
// player replaces it. An erased player, or one that is not there, NOT_FOUND;
// a user linked to another player, ALREADY_EXISTS.
func (s *Service) RecordLogin(ctx context.Context, req *playerv1.RecordLoginRequest) (*playerv1.RecordLoginResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	issuer, user := req.GetLogin().GetIssuer(), req.GetLogin().GetUserId()
	if !strings.HasPrefix(issuer, "https://") && !strings.HasPrefix(issuer, "http://") || len(issuer) > maxLoginBytes {
		return nil, status.Error(codes.InvalidArgument, "login.issuer: not the URL of a realm")
	}
	if user == "" || len(user) > maxLoginBytes {
		return nil, status.Error(codes.InvalidArgument, "login.user_id: empty or too long")
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	recorded, err := playerdb.New().RecordLogin(ctx, s.pool, playerdb.RecordLoginParams{Issuer: issuer, UserID: user, PlayerID: playerID, BrandID: brandID})
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr) && pgErr.ConstraintName == loginConstraint:
		return nil, status.Error(codes.AlreadyExists, "the user is the login of another player")
	case err != nil:
		return nil, answer(err)
	case recorded == 0:
		return nil, status.Error(codes.NotFound, "no such player")
	}
	return &playerv1.RecordLoginResponse{}, nil
}

// loginConstraint is the unique index of the users of the links.
const loginConstraint = "player_logins_user_unique"

// loginOf is the link of a player of the brand to its user, nil when none
// is recorded.
func loginOf(ctx context.Context, q *playerdb.Queries, db playerdb.DBTX, playerID, brandID uuid.UUID) (*playerv1.Login, error) {
	row, err := q.GetLogin(ctx, db, playerdb.GetLoginParams{PlayerID: playerID, BrandID: brandID})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, err
	}
	return &playerv1.Login{Issuer: row.Issuer, UserId: row.UserID}, nil
}

// FinishRegistration finishes the registration of a live player of the
// brand once BFF has made its login: from then on the player is found by its
// email, and the hash of the key of its sign-up is gone. A finished one gets
// the same empty answer; an erased one, or one that is not there, NOT_FOUND.
func (s *Service) FinishRegistration(ctx context.Context, req *playerv1.FinishRegistrationRequest) (*playerv1.FinishRegistrationResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	q := playerdb.New()
	finished, err := q.FinishRegistration(ctx, s.pool, playerdb.FinishRegistrationParams{PlayerID: playerID, BrandID: brandID})
	if err != nil {
		return nil, answer(err)
	}
	if finished == 0 {
		// Finished before, or not there to finish.
		if _, err := q.GetRegistration(ctx, s.pool, playerdb.GetRegistrationParams{PlayerID: playerID, BrandID: brandID}); err != nil {
			return nil, answer(err)
		}
	}
	return &playerv1.FinishRegistrationResponse{}, nil
}

// GetProfile reads the profile of a live player of the brand and writes the
// row of the read to the journal in the same transaction: a read whose row
// is not written gets no answer. The fields are opened after the commit,
// with the connection given back. A player that is not there, or erased,
// gets NOT_FOUND.
func (s *Service) GetProfile(ctx context.Context, req *playerv1.GetProfileRequest) (*playerv1.GetProfileResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	row, err := s.readProfile(ctx, brandID, playerID)
	if err != nil {
		return nil, err
	}
	profile, err := s.profileOf(playerID, row)
	if err != nil {
		return nil, err
	}
	return &playerv1.GetProfileResponse{Profile: profile}, nil
}

// profileOf opens the sealed profile of the player, read with its row in
// the journal, after the connection is given back.
func (s *Service) profileOf(playerID uuid.UUID, row playerdb.GetProfileRow) (*playerv1.Profile, error) {
	player := playerID.String()
	dataKey, err := s.keys.Unwrap(player, row.Wrapped)
	if err != nil {
		return nil, internal(err)
	}
	fullName, err := s.open(dataKey, player, fieldFullName, row.FullName)
	if err != nil {
		return nil, internal(err)
	}
	email, err := s.open(dataKey, player, fieldEmail, row.Email)
	if err != nil {
		return nil, internal(err)
	}
	limit, err := limitOf(row.DailyStake)
	if err != nil {
		return nil, internal(err)
	}
	return &playerv1.Profile{
		PlayerId:  player,
		FullName:  string(fullName),
		Email:     string(email),
		Status:    statusOf(row.Status),
		Currency:  row.Currency,
		Limits:    &playerv1.Limits{DailyStake: limit},
		KycStatus: kycOf(row.KycStatus),
	}, nil
}

// readProfile reads the sealed profile of the player and writes the row of
// the read to the journal, in one transaction, on a turn it gives back
// however the transaction ends, a panic included.
func (s *Service) readProfile(ctx context.Context, brandID, playerID uuid.UUID) (playerdb.GetProfileRow, error) {
	done, err := s.turn(ctx)
	if err != nil {
		return playerdb.GetProfileRow{}, err
	}
	defer done()
	var row playerdb.GetProfileRow
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := playerdb.New()
		var err error
		if row, err = q.GetProfile(ctx, tx, playerdb.GetProfileParams{PlayerID: playerID, BrandID: brandID}); err != nil {
			return err
		}
		if s.beforeAudit != nil {
			if err := s.beforeAudit(ctx); err != nil {
				return err
			}
		}
		return q.InsertAudit(ctx, tx, playerdb.InsertAuditParams{
			PlayerID:  playerID,
			ActorID:   playerID.String(),
			ActorRole: actorRolePlayer,
			Purpose:   purposeSelfView,
			TraceID:   traceID(ctx),
		})
	})
	if err != nil {
		return playerdb.GetProfileRow{}, answer(err)
	}
	return row, nil
}

// SetLimits sets the daily limit of a live player of the brand. A limit
// that is the one in force changes nothing: no version and no event, the
// same answer. Another one is written with the next version and its
// PlayerUpdated. An empty limit is no limit.
func (s *Service) SetLimits(ctx context.Context, req *playerv1.SetLimitsRequest) (*playerv1.SetLimitsResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	var limit pgtype.Text
	if text := req.GetLimits().GetDailyStake(); text != "" {
		amount, err := money.Parse(text)
		if err != nil || amount.Sign() < 0 {
			return nil, status.Error(codes.InvalidArgument, "limits.daily_stake: not an amount of zero or more")
		}
		limit = pgtype.Text{String: amount.String(), Valid: true}
	}

	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	var inForce string
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := playerdb.New()
		row, err := q.SetLimits(ctx, tx, playerdb.SetLimitsParams{DailyStake: limit, PlayerID: playerID, BrandID: brandID})
		if errors.Is(err, pgx.ErrNoRows) {
			// The limit is the one in force, or the player is not there.
			inForce, err = q.GetLimits(ctx, tx, playerdb.GetLimitsParams{PlayerID: playerID, BrandID: brandID})
			return err
		}
		if err != nil {
			return err
		}
		inForce = row.DailyStake
		normalized, err := limitOf(row.DailyStake)
		if err != nil {
			return err
		}
		return s.publish(ctx, tx, brandID, playerID, row.Version, row.Status, row.Currency, normalized, false)
	})
	if err != nil {
		return nil, answer(err)
	}
	normalized, err := limitOf(inForce)
	if err != nil {
		return nil, internal(err)
	}
	return &playerv1.SetLimitsResponse{Limits: &playerv1.Limits{DailyStake: normalized}}, nil
}

// SubmitKyc is the stub of KYC: the number of the document is sealed with
// the data key of the player and kept, and the status is SUBMITTED. Other
// services do not know the status, so there is no event. A player that is
// not there, or erased, gets NOT_FOUND.
func (s *Service) SubmitKyc(ctx context.Context, req *playerv1.SubmitKycRequest) (*playerv1.SubmitKycResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	document := pii.String(req.GetDocumentNumber())
	if n := len(document.Reveal()); n == 0 || n > maxDocumentBytes || !utf8.ValidString(document.Reveal()) {
		return nil, status.Errorf(codes.InvalidArgument, "document_number: must be 1 to %d bytes of UTF-8", maxDocumentBytes)
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	q := playerdb.New()
	wrapped, err := q.GetKey(ctx, s.pool, playerdb.GetKeyParams{PlayerID: playerID, BrandID: brandID})
	if err != nil {
		return nil, answer(err)
	}
	player := playerID.String()
	dataKey, err := s.keys.Unwrap(player, wrapped)
	if err != nil {
		return nil, internal(err)
	}
	sealed, err := pii.Seal(dataKey, player, fieldDocument, []byte(document.Reveal()))
	if err != nil {
		return nil, internal(err)
	}
	// A player erased since its key was read keeps no ciphertext: the
	// statement writes only a live player.
	written, err := q.SubmitKyc(ctx, s.pool, playerdb.SubmitKycParams{DocumentNumber: sealed, PlayerID: playerID, BrandID: brandID})
	if err != nil {
		return nil, answer(err)
	}
	if written == 0 {
		return nil, status.Error(codes.NotFound, "no such player")
	}
	return &playerv1.SubmitKycResponse{KycStatus: playerv1.KycStatus_KYC_STATUS_SUBMITTED}, nil
}

// eraseAttempts is how many times Erase looks at the row of the player: a
// Register that commits between its statements is seen the next time.
const eraseAttempts = 3

// Erase destroys the data key of the player and its blind index, clears its
// ciphertexts and keeps its row as a tombstone, with the next version and
// PlayerUpdated deleted in the outbox (crypto-shredding, DEC-100142). Bets
// and the ledger keep the player by its id, and nothing of them changes.
//
// It answers the link of the player to its user RecordLogin recorded, whose
// user BFF removes from the realm next; none when none was recorded.
//
// It may be called again: an erased player gets the same answer and no
// event. A player that never registered gets a tombstone of version 1
// and its event, so that a later Register is refused. A player of another
// brand gets NOT_FOUND.
func (s *Service) Erase(ctx context.Context, req *playerv1.EraseRequest) (*playerv1.EraseResponse, error) {
	brandID, playerID, err := ids(req.GetBrandId(), req.GetPlayerId())
	if err != nil {
		return nil, err
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	again := false
	for range eraseAttempts {
		again = false
		err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			q := playerdb.New()
			err := s.eraseLive(ctx, tx, q, brandID, playerID)
			if err == nil || !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			state, err := q.GetPlayerState(ctx, tx, playerID)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				inserted, err := q.InsertTombstone(ctx, tx, playerdb.InsertTombstoneParams{PlayerID: playerID, BrandID: brandID})
				if err != nil {
					return err
				}
				if inserted == 0 {
					again = true
					return nil
				}
				return s.publish(ctx, tx, brandID, playerID, 1, statusActive, "", "", true)
			case err != nil:
				return err
			case state.BrandID != brandID:
				return status.Error(codes.NotFound, "no such player")
			case state.ErasedAt == nil:
				// Registered after the statement above began.
				again = true
			}
			return nil
		})
		if err != nil || !again {
			break
		}
	}
	switch {
	case err != nil:
		return nil, answer(err)
	case again:
		return nil, status.Error(codes.Unavailable, "the player is being registered, try again")
	}
	// The link outlives the erasure: BFF removes its user next, and a repeat
	// gets it again.
	login, err := loginOf(ctx, playerdb.New(), s.pool, playerID, brandID)
	if err != nil {
		return nil, answer(err)
	}
	return &playerv1.EraseResponse{Login: login}, nil
}

// eraseLive erases a live player of the brand in tx: its ciphertexts, its
// key and its index go, and PlayerUpdated deleted with the next version goes
// to the outbox. pgx.ErrNoRows when there is no live player to erase.
func (s *Service) eraseLive(ctx context.Context, tx pgx.Tx, q *playerdb.Queries, brandID, playerID uuid.UUID) error {
	row, err := q.ErasePlayer(ctx, tx, playerdb.ErasePlayerParams{PlayerID: playerID, BrandID: brandID})
	if err != nil {
		return err
	}
	if err := q.DeleteKey(ctx, tx, playerID); err != nil {
		return err
	}
	if err := q.DeleteIndex(ctx, tx, playerID); err != nil {
		return err
	}
	limit, err := limitOf(row.DailyStake)
	if err != nil {
		return err
	}
	return s.publish(ctx, tx, brandID, playerID, row.Version, row.Status, row.Currency, limit, true)
}

// FindPlayer finds the live player of an email in the brand, its
// registration finished, by the blind index alone: nothing is decrypted,
// and the email never leaves the service. A brand that is no UUID, an email
// that is no address and an email of nobody are all NOT_FOUND, so that the
// answer tells nothing of which.
//
// Without an actor it is the sign-in of BFF (PR-100303). With one it is the
// search of a member of staff (DEC-100169): the player found is written to
// the journal in the transaction of the search, with the subject and the
// role of the member of staff, and the answer carries its summary, nothing
// personal in it.
func (s *Service) FindPlayer(ctx context.Context, req *playerv1.FindPlayerRequest) (*playerv1.FindPlayerResponse, error) {
	brandID, err := uuid.Parse(req.GetBrandId())
	email := pii.String(strings.TrimSpace(req.GetEmail()))
	if err != nil || brandID == uuid.Nil || checkEmail(email) != nil {
		return nil, status.Error(codes.NotFound, "no such player")
	}
	staff := req.GetActorId() != "" || req.GetActorRole() != ""
	if staff {
		actor := req.GetActorId()
		if len(actor) > maxActorBytes || !utf8.ValidString(actor) || strings.ContainsRune(actor, 0) || actor == "" || actor == uuid.Nil.String() {
			return nil, status.Errorf(codes.InvalidArgument, "actor_id: must be 1 to %d bytes of text", maxActorBytes)
		}
		if !slices.Contains(staffRoles, req.GetActorRole()) {
			return nil, status.Errorf(codes.InvalidArgument, "actor_role: must be one of %s", strings.Join(staffRoles, ", "))
		}
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	if !staff {
		playerID, found, err := s.FindByEmail(ctx, brandID, email.Reveal())
		switch {
		case err != nil:
			return nil, answer(err)
		case !found:
			return nil, status.Error(codes.NotFound, "no such player")
		}
		return &playerv1.FindPlayerResponse{PlayerId: playerID.String()}, nil
	}

	var row playerdb.GetSummaryRow
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := playerdb.New()
		playerID, err := q.FindByEmailIndex(ctx, tx, playerdb.FindByEmailIndexParams{
			BrandID: brandID, EmailHmac: s.keys.BlindIndex(brandID.String(), email.Reveal()),
		})
		if err != nil {
			return err
		}
		if row, err = q.GetSummary(ctx, tx, playerdb.GetSummaryParams{PlayerID: playerID, BrandID: brandID}); err != nil {
			return err
		}
		return q.InsertAudit(ctx, tx, playerdb.InsertAuditParams{
			PlayerID:  playerID,
			ActorID:   req.GetActorId(),
			ActorRole: req.GetActorRole(),
			Purpose:   purposeStaffSearch,
			TraceID:   traceID(ctx),
		})
	})
	if err != nil {
		return nil, answer(err)
	}
	summary, err := summaryOf(playerdb.ListPlayersRow(row))
	if err != nil {
		return nil, internal(err)
	}
	return &playerv1.FindPlayerResponse{PlayerId: row.PlayerID.String(), Player: summary}, nil
}

// The size of a page of ListPlayers: what a request that names none gets,
// and the most any request gets.
const (
	defaultPlayersPage = 20
	maxPlayersPage     = 100
)

// ListPlayers lists the live players of the brand whose registration is
// finished, the newest first, a page at a time, without personal data
// (DEC-100169): nothing is decrypted, and the journal has no row for it. It
// works on a turn, as every call that reads the database.
func (s *Service) ListPlayers(ctx context.Context, req *playerv1.ListPlayersRequest) (*playerv1.ListPlayersResponse, error) {
	brandID, err := uuid.Parse(req.GetBrandId())
	if err != nil || brandID == uuid.Nil {
		return nil, status.Error(codes.InvalidArgument, "brand_id: not a UUID")
	}
	size := req.GetPageSize()
	switch {
	case size < 0:
		return nil, status.Error(codes.InvalidArgument, "page_size: negative")
	case size == 0:
		size = defaultPlayersPage
	case size > maxPlayersPage:
		size = maxPlayersPage
	}
	afterAt, afterID, err := readPlayersPage(req.GetPageToken())
	if err != nil {
		return nil, err
	}
	done, err := s.turn(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := playerdb.New().ListPlayers(ctx, s.pool, playerdb.ListPlayersParams{
		BrandID: brandID, AfterCreatedAt: afterAt, AfterPlayerID: afterID, PageSize: size + 1,
	})
	done()
	if err != nil {
		return nil, answer(err)
	}
	response := &playerv1.ListPlayersResponse{}
	if len(rows) > int(size) {
		rows = rows[:size]
		last := rows[len(rows)-1]
		response.NextPageToken = playersPage(last.CreatedAt, last.PlayerID)
	}
	for _, row := range rows {
		summary, err := summaryOf(row)
		if err != nil {
			return nil, internal(err)
		}
		response.Players = append(response.Players, summary)
	}
	return response, nil
}

// summaryOf is a player as the back-office lists it: no personal data.
func summaryOf(row playerdb.ListPlayersRow) (*playerv1.PlayerSummary, error) {
	limit, err := limitOf(row.DailyStake)
	if err != nil {
		return nil, err
	}
	id := row.PlayerID.String()
	return &playerv1.PlayerSummary{
		PlayerId:  id,
		MaskedId:  maskedID(id),
		Status:    statusOf(row.Status),
		Currency:  row.Currency,
		KycStatus: kycOf(row.KycStatus),
		Limits:    &playerv1.Limits{DailyStake: limit},
		CreatedAt: timestamppb.New(row.CreatedAt),
	}, nil
}

// maskedID is what a screen of the back-office shows of a player: "pl_" and
// the last six characters of its id (MEC-WEB).
func maskedID(playerID string) string {
	return "pl_" + playerID[len(playerID)-6:]
}

// The first page of ListPlayers starts after every player.
var firstPlayersPageAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)

// playersPage is where the next page of ListPlayers starts: after the last
// player of this one, by the moment of its registration, in microseconds
// as the database keeps it, and its id.
func playersPage(createdAt time.Time, playerID uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(createdAt.UnixMicro(), 10) + "_" + playerID.String()))
}

func readPlayersPage(token string) (time.Time, uuid.UUID, error) {
	if token == "" {
		return firstPlayersPageAt, uuid.Nil, nil
	}
	refused := status.Error(codes.InvalidArgument, "page_token: not one ListPlayers gave")
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	micros, id, found := strings.Cut(string(decoded), "_")
	if !found {
		return time.Time{}, uuid.Nil, refused
	}
	at, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	playerID, err := uuid.Parse(id)
	if err != nil {
		return time.Time{}, uuid.Nil, refused
	}
	return time.UnixMicro(at).UTC(), playerID, nil
}

// FindByEmail returns the live player of the brand with this email whose
// registration is finished, by the blind index alone: no field is
// decrypted. found is false when there is none, for an unfinished
// registration, and for an erased player, whose index is gone.
func (s *Service) FindByEmail(ctx context.Context, brandID uuid.UUID, email string) (playerID uuid.UUID, found bool, err error) {
	playerID, err = playerdb.New().FindByEmailIndex(ctx, s.pool, playerdb.FindByEmailIndexParams{
		BrandID: brandID, EmailHmac: s.keys.BlindIndex(brandID.String(), email),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("player: find by email: %w", err)
	}
	return playerID, true, nil
}

// publish writes PlayerUpdated, the whole state of the player other
// services know, without personal data, into the outbox in tx. Its key is
// the player: the transactions that write it hold the row of the player
// (outbox).
func (s *Service) publish(ctx context.Context, tx pgx.Tx, brandID, playerID uuid.UUID, version int64, playerStatus, currency, limit string, deleted bool) error {
	return outbox.Add(ctx, tx, outbox.Event{
		Topic: s.topic,
		Key:   playerID.String(),
		Message: &playerv1.PlayerUpdated{
			Envelope: &commonv1.Envelope{
				EventId:       uuid.Must(uuid.NewV7()).String(),
				EntityVersion: version,
				BrandId:       brandID.String(),
				OccurredAt:    timestamppb.New(time.Now()),
			},
			PlayerId: playerID.String(),
			Status:   statusOf(playerStatus),
			Currency: currency,
			Limits:   &playerv1.Limits{DailyStake: limit},
			Deleted:  deleted,
		},
	})
}

// ids reads the brand and the player of a request: both are UUIDs, from the
// token BFF checked.
func ids(brand, player string) (brandID, playerID uuid.UUID, err error) {
	if brandID, err = uuid.Parse(brand); err != nil || brandID == uuid.Nil {
		return uuid.Nil, uuid.Nil, status.Error(codes.InvalidArgument, "brand_id: not a UUID")
	}
	if playerID, err = uuid.Parse(player); err != nil || playerID == uuid.Nil {
		return uuid.Nil, uuid.Nil, status.Error(codes.InvalidArgument, "player_id: not a UUID")
	}
	return brandID, playerID, nil
}

// checkName: 1 to 200 bytes of UTF-8, not only spaces. The error never
// quotes the value.
func checkName(name pii.String) error {
	value := name.Reveal()
	if len(value) > maxNameBytes || strings.TrimSpace(value) == "" || !utf8.ValidString(value) {
		return status.Errorf(codes.InvalidArgument, "full_name: must be 1 to %d bytes of UTF-8", maxNameBytes)
	}
	return nil
}

// checkEmail: at most 254 bytes, a local part and a domain around one @, no
// space. The error never quotes the value.
func checkEmail(email pii.String) error {
	value := email.Reveal()
	local, domain, found := strings.Cut(value, "@")
	if len(value) > maxEmailBytes || !found || local == "" || domain == "" || strings.Contains(domain, "@") ||
		strings.ContainsAny(value, " \t\r\n") || !utf8.ValidString(value) {
		return status.Errorf(codes.InvalidArgument, "email: must be an address of at most %d bytes", maxEmailBytes)
	}
	return nil
}

// limitOf writes a limit as the table gives it, the text of a numeric or
// empty, the way the contracts write an amount: 150, not 150.000000000000000000.
func limitOf(text string) (string, error) {
	if text == "" {
		return "", nil
	}
	amount, err := money.Parse(text)
	if err != nil {
		return "", err
	}
	return amount.String(), nil
}

func statusOf(s string) playerv1.PlayerStatus {
	if s == statusBlocked {
		return playerv1.PlayerStatus_PLAYER_STATUS_BLOCKED
	}
	return playerv1.PlayerStatus_PLAYER_STATUS_ACTIVE
}

func kycOf(s string) playerv1.KycStatus {
	if s == kycSubmitted {
		return playerv1.KycStatus_KYC_STATUS_SUBMITTED
	}
	return playerv1.KycStatus_KYC_STATUS_NOT_SUBMITTED
}

// traceID is the trace of the call, for the journal; empty without one.
func traceID(ctx context.Context) string {
	if span := trace.SpanContextFromContext(ctx); span.HasTraceID() {
		return span.TraceID().String()
	}
	return ""
}

// refusal is a status with the reason of the refusal in its ErrorInfo.
func refusal(code codes.Code, reason, message string) error {
	plain := status.New(code, message)
	detailed, err := plain.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: errorDomain})
	if err != nil {
		return plain.Err()
	}
	return detailed.Err()
}

// isViolationOf tells the error of the unique index or the constraint named.
func isViolationOf(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == constraint
}

// answer turns an error of a transaction into the status of the call: a
// status as it is, no row NOT_FOUND, an expired deadline or a cancel their
// code, and a failure of the database UNAVAILABLE, which BFF answers 503 and
// a client may repeat. The text of a status never holds what the request
// carried: the error of the driver names the statement and the constraint,
// not the values of the row.
func answer(err error) error {
	if _, isStatus := status.FromError(err); isStatus {
		return err
	}
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return status.Error(codes.NotFound, "no such player")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	}
	return status.Error(codes.Unavailable, "player-service: the database: "+err.Error())
}

// internal is the status of a failure of the service itself: a key that
// does not open, a random source that fails. Its text names the step, never
// a value: BFF writes it to its log on a 5xx.
func internal(err error) error {
	return status.Error(codes.Internal, "player-service: "+err.Error())
}
