package betting

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting/betdb"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The settings of a brand (DEC-100166): what the site of the brand shows,
// and the currencies, their decimals and the bounds of a stake its bets and
// deposits are checked against. wallet-service owns them because it checks
// the bets: no event and no projection carries them. A brand without
// settings takes the currencies and the bounds of the configuration.

// Themes are the palettes of the design tokens a brand may name. A new one
// comes with a commit that adds its tokens and their check of contrast; the
// database keeps the name only.
var Themes = []string{"nord", "solar"}

// The reasons of the refusals a client tells apart, in the ErrorInfo of
// their status: BFF answers them 409 with the reason as the code.
const (
	// ReasonStaleVersion: UpdateBrand from a version that is not the
	// current one.
	ReasonStaleVersion = "STALE_VERSION"
	// ReasonDomainTaken: UpdateBrand with a domain another brand has.
	ReasonDomainTaken = "DOMAIN_TAKEN"
	// ReasonBetVoided: SettleBetManually of a voided bet.
	ReasonBetVoided = "BET_VOIDED"
	// ReasonAlreadySettledManually: SettleBetManually of a bet settled by
	// hand with another outcome.
	ReasonAlreadySettledManually = "ALREADY_SETTLED_MANUALLY"
	// errorDomain is the domain of the ErrorInfo.
	errorDomain = "wallet.pocketbook"
)

// brandsDomainIndex is the unique index of the domain of a brand.
const brandsDomainIndex = "brands_domain_unique"

// The limits of the fields of the settings, as the table holds them.
const (
	maxBrandName      = 100
	maxBrandDomain    = 253
	maxBrandRegion    = 64
	maxBrandOperator  = 200
	maxBrandLicense   = 200
	maxBrandDecimals  = 18
	brandDomainFormat = `^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$`
	brandLocaleFormat = `^[a-z]{2,3}(-[A-Z]{2})?$`
)

var (
	brandDomain = regexp.MustCompile(brandDomainFormat)
	brandLocale = regexp.MustCompile(brandLocaleFormat)
)

// refusal is a status with the reason of the refusal in its ErrorInfo.
func refusal(code codes.Code, reason, message string) error {
	plain := status.New(code, message)
	detailed, err := plain.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: errorDomain})
	if err != nil {
		return plain.Err()
	}
	return detailed.Err()
}

// currencyRule is the bounds of a stake in a currency: those of the
// currency of the brand, or of the configuration for a brand without
// settings.
type currencyRule struct {
	stakeMin money.Amount
	stakeMax money.Amount
}

// currencyRuleOf reads the currency of the brand in tx by the keys of the
// tables, without a lock (MEC-BET-PLACEMENT), and checks the amount against
// it: a currency the brand has not enabled, or an amount with more digits
// after the point than the currency has, is INVALID_ARGUMENT, which leaves
// nothing stored. A brand without settings takes the bounds of the
// configuration, and its amounts any digits the ledger keeps.
func (s *Server) currencyRuleOf(ctx context.Context, tx pgx.Tx, brandID uuid.UUID, currency string, amount money.Amount) (currencyRule, error) {
	row, err := betdb.New().FindBrandCurrency(ctx, tx, betdb.FindBrandCurrencyParams{BrandID: brandID, Currency: currency})
	if errors.Is(err, pgx.ErrNoRows) {
		return currencyRule{stakeMin: s.cfg.StakeMin, stakeMax: s.cfg.StakeMax}, nil
	}
	if err != nil {
		return currencyRule{}, fmt.Errorf("read the currency of the brand: %w", err)
	}
	if !row.Listed || !row.Enabled {
		return currencyRule{}, invalid("currency %q is not enabled for the brand", currency)
	}
	if amount.Places() > int(row.Decimals) {
		return currencyRule{}, invalid("the amount has more than %d digits after the point, the decimals of %s", row.Decimals, currency)
	}
	return currencyRule{stakeMin: row.StakeMin, stakeMax: row.StakeMax}, nil
}

// GetBrand returns the settings of a brand. A brand without settings gets
// those of the configuration, at version 0.
func (s *Server) GetBrand(ctx context.Context, req *walletv1.GetBrandRequest) (*walletv1.GetBrandResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	queries := betdb.New()
	row, err := queries.GetBrand(ctx, s.pool, brandID)
	if errors.Is(err, pgx.ErrNoRows) {
		return &walletv1.GetBrandResponse{Brand: s.configuredBrand(brandID)}, nil
	}
	if err != nil {
		return nil, s.internal(ctx, "GetBrand", err)
	}
	currencies, err := queries.ListBrandCurrencies(ctx, s.pool, row.ID)
	if err != nil {
		return nil, s.internal(ctx, "GetBrand", err)
	}
	return &walletv1.GetBrandResponse{Brand: brandProto(row, currencies)}, nil
}

// GetPublicBrand returns what the site of a brand shows of its settings,
// the brand found by its domain, the case aside: no version, and only the
// currencies the brand has enabled. Which of the settings a guest sees is a
// rule of the service, not of BFF, which passes the answer on. A domain no
// brand has is NOT_FOUND, a brand without settings among them: its site has
// nothing to show.
func (s *Server) GetPublicBrand(ctx context.Context, req *walletv1.GetPublicBrandRequest) (*walletv1.GetPublicBrandResponse, error) {
	if !validDomain(req.GetDomain()) {
		return nil, status.Error(codes.NotFound, "no brand has this domain")
	}
	queries := betdb.New()
	row, err := queries.GetBrandByDomain(ctx, s.pool, req.GetDomain())
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "no brand has this domain")
	}
	if err != nil {
		return nil, s.internal(ctx, "GetPublicBrand", err)
	}
	currencies, err := queries.ListBrandCurrencies(ctx, s.pool, row.ID)
	if err != nil {
		return nil, s.internal(ctx, "GetPublicBrand", err)
	}
	full := brandProto(betdb.GetBrandRow(row), currencies)
	public := &walletv1.PublicBrand{
		BrandId: full.GetBrandId(), Name: full.GetName(), Domain: full.GetDomain(), Region: full.GetRegion(),
		Locale: full.GetLocale(), Theme: full.GetTheme(), Operator: full.GetOperator(), License: full.GetLicense(),
		AcceptHigherOdds: full.GetAcceptHigherOdds(),
	}
	for _, c := range full.GetCurrencies() {
		if c.GetEnabled() {
			public.Currencies = append(public.Currencies, c)
		}
	}
	return &walletv1.GetPublicBrandResponse{Brand: public}, nil
}

// ListBrands returns the brands with settings by id, a page at a time: the
// list root picks a brand from. A brand without settings is left out, as
// root acts only in a brand that has them.
func (s *Server) ListBrands(ctx context.Context, req *walletv1.ListBrandsRequest) (*walletv1.ListBrandsResponse, error) {
	size, err := pageSizeOf(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	after, valid := readIDToken(req.GetPageToken(), uuid.Nil)
	if !valid {
		return nil, invalid("page_token %q is not one ListBrands gave", req.GetPageToken())
	}
	// One more than the page: whether there is a next page.
	rows, err := betdb.New().ListBrands(ctx, s.pool, betdb.ListBrandsParams{AfterID: after, PageSize: size + 1})
	if err != nil {
		return nil, s.internal(ctx, "ListBrands", err)
	}
	response := &walletv1.ListBrandsResponse{}
	if len(rows) > int(size) {
		rows = rows[:size]
		response.NextPageToken = idToken(rows[len(rows)-1].ID)
	}
	for _, row := range rows {
		response.Brands = append(response.Brands, &walletv1.BrandSummary{BrandId: row.ID.String(), Name: row.Name, Domain: row.Domain})
	}
	return response, nil
}

// configuredBrand is the brand of the configuration: every currency the
// service takes, enabled, with the bounds of the configuration and the 18
// decimals of the ledger, the first one the default; nothing to show on a
// site, and version 0.
func (s *Server) configuredBrand(brandID uuid.UUID) *walletv1.Brand {
	brand := &walletv1.Brand{BrandId: brandID.String(), Version: 0}
	for i, currency := range s.cfg.Currencies {
		brand.Currencies = append(brand.Currencies, &walletv1.BrandCurrency{
			Currency:  currency,
			Decimals:  maxBrandDecimals,
			StakeMin:  s.cfg.StakeMin.String(),
			StakeMax:  s.cfg.StakeMax.String(),
			Enabled:   true,
			IsDefault: i == 0,
		})
	}
	return brand
}

func brandProto(row betdb.GetBrandRow, currencies []betdb.ListBrandCurrenciesRow) *walletv1.Brand {
	brand := &walletv1.Brand{
		BrandId:          row.ID.String(),
		Name:             row.Name,
		Domain:           row.Domain,
		Region:           row.Region,
		Locale:           row.Locale,
		Theme:            row.Theme,
		Operator:         row.Operator,
		License:          row.License,
		AcceptHigherOdds: row.AcceptHigherOdds,
		Version:          row.Version,
	}
	for _, c := range currencies {
		brand.Currencies = append(brand.Currencies, &walletv1.BrandCurrency{
			Currency:  c.Currency,
			Decimals:  c.Decimals,
			StakeMin:  c.StakeMin.String(),
			StakeMax:  c.StakeMax.String(),
			Enabled:   c.Enabled,
			IsDefault: c.IsDefault,
		})
	}
	return brand
}

// brandCurrency is a currency of the settings that could be read.
type brandCurrency struct {
	currency           string
	decimals           int16
	stakeMin, stakeMax money.Amount
	enabled, isDefault bool
}

// UpdateBrand writes the settings of a brand from the version the caller
// read (DEC-100175): version 0 creates them at version 1, any other changes
// that version into the next. The brand row and its currencies change in
// one transaction; the currencies are written whole. A version that is gone
// is ABORTED STALE_VERSION, a domain of another brand ALREADY_EXISTS
// DOMAIN_TAKEN, settings that break a rule INVALID_ARGUMENT.
func (s *Server) UpdateBrand(ctx context.Context, req *walletv1.UpdateBrandRequest) (*walletv1.UpdateBrandResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	if req.GetVersion() < 0 {
		return nil, invalid("version %d is negative", req.GetVersion())
	}
	settings := req.GetBrand()
	if err := s.checkBrand(settings); err != nil {
		return nil, err
	}
	currencies, err := s.readBrandCurrencies(settings.GetCurrencies())
	if err != nil {
		return nil, err
	}

	queries := betdb.New()
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var changed int64
		var err error
		if req.GetVersion() == 0 {
			changed, err = queries.InsertBrand(ctx, tx, betdb.InsertBrandParams{
				ID: brandID, Name: settings.GetName(), Domain: settings.GetDomain(), Region: settings.GetRegion(),
				Locale: settings.GetLocale(), Theme: settings.GetTheme(), Operator: settings.GetOperator(),
				License: settings.GetLicense(), AcceptHigherOdds: settings.GetAcceptHigherOdds(),
			})
		} else {
			changed, err = queries.UpdateBrand(ctx, tx, betdb.UpdateBrandParams{
				ID: brandID, Version: req.GetVersion(), Name: settings.GetName(), Domain: settings.GetDomain(),
				Region: settings.GetRegion(), Locale: settings.GetLocale(), Theme: settings.GetTheme(),
				Operator: settings.GetOperator(), License: settings.GetLicense(), AcceptHigherOdds: settings.GetAcceptHigherOdds(),
			})
		}
		if err != nil {
			return err
		}
		if changed != 1 {
			return errStaleVersion
		}
		// The row of the brand is locked by its insert or its update: two
		// changes of one brand write their currencies one after the other.
		if err := queries.DeleteBrandCurrencies(ctx, tx, brandID); err != nil {
			return err
		}
		for _, c := range currencies {
			err := queries.InsertBrandCurrency(ctx, tx, betdb.InsertBrandCurrencyParams{
				BrandID: brandID, Currency: c.currency, Decimals: c.decimals,
				StakeMin: c.stakeMin, StakeMax: c.stakeMax, Enabled: c.enabled, IsDefault: c.isDefault,
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, errStaleVersion):
		return nil, refusal(codes.Aborted, ReasonStaleVersion, "the settings of the brand have another version now: read them again")
	case errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == brandsDomainIndex:
		return nil, refusal(codes.AlreadyExists, ReasonDomainTaken, "another brand has this domain")
	case err != nil:
		return nil, s.internal(ctx, "UpdateBrand", err)
	}
	answer, err := s.GetBrand(ctx, &walletv1.GetBrandRequest{BrandId: brandID.String()})
	if err != nil {
		return nil, err
	}
	return &walletv1.UpdateBrandResponse{Brand: answer.GetBrand()}, nil
}

// errStaleVersion means that the settings have another version than the one
// the caller read.
var errStaleVersion = errors.New("the settings of the brand have another version")

// checkBrand checks the fields of the settings but the currencies.
func (s *Server) checkBrand(b *walletv1.Brand) error {
	text := func(field, value string, longest int) error {
		if value == "" || len(value) > longest || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return invalid("%s must be 1 to %d bytes of text", field, longest)
		}
		return nil
	}
	for _, field := range []struct {
		name, value string
		longest     int
	}{
		{"name", b.GetName(), maxBrandName},
		{"region", b.GetRegion(), maxBrandRegion},
		{"operator", b.GetOperator(), maxBrandOperator},
		{"license", b.GetLicense(), maxBrandLicense},
	} {
		if err := text(field.name, field.value, field.longest); err != nil {
			return err
		}
	}
	switch {
	case !validDomain(b.GetDomain()):
		return invalid("domain must be a host name of at most %d bytes, without a port", maxBrandDomain)
	case !brandLocale.MatchString(b.GetLocale()):
		return invalid("locale must be a language and maybe a region, such as en-IE")
	case !slices.Contains(Themes, b.GetTheme()):
		return invalid("theme must be one of %s", strings.Join(Themes, ", "))
	}
	return nil
}

func validDomain(domain string) bool {
	return len(domain) <= maxBrandDomain && brandDomain.MatchString(domain)
}

// readBrandCurrencies reads the currencies of the settings: each one the
// service takes, once; its decimals 0 to 18; its bounds above zero, the
// minimum not above the maximum, the maximum not above WALLET_STAKE_MAX,
// with no more digits after the point than the currency has; exactly one
// the default, and enabled.
//
// The ceiling of the configuration keeps the bound of a payout: a payout is
// at most WALLET_STAKE_MAX times FEED_RAW_ODDS_MAX, which numeric(36,18)
// holds (DEC-100138). A brand that took larger stakes could win a payout
// that fits no column, and its bet would stay in the hold (PR-100398).
func (s *Server) readBrandCurrencies(given []*walletv1.BrandCurrency) ([]brandCurrency, error) {
	if len(given) == 0 {
		return nil, invalid("a brand has one currency at least")
	}
	var (
		read     []brandCurrency
		defaults int
	)
	for _, c := range given {
		code := c.GetCurrency()
		if !slices.Contains(s.cfg.Currencies, code) {
			return nil, invalid("currency %q is not one of %s", code, strings.Join(s.cfg.Currencies, ", "))
		}
		if slices.ContainsFunc(read, func(r brandCurrency) bool { return r.currency == code }) {
			return nil, invalid("currency %q is named twice", code)
		}
		if c.GetDecimals() < 0 || c.GetDecimals() > maxBrandDecimals {
			return nil, invalid("the decimals of %s must be 0 to %d", code, maxBrandDecimals)
		}
		stakeMin, errMin := money.Parse(c.GetStakeMin())
		stakeMax, errMax := money.Parse(c.GetStakeMax())
		switch {
		case errMin != nil || errMax != nil:
			return nil, invalid("the bounds of %s are not decimal numbers", code)
		case stakeMin.Sign() <= 0:
			return nil, invalid("the least stake of %s must be above zero", code)
		case stakeMin.Cmp(stakeMax) > 0:
			return nil, invalid("the least stake of %s is above the most", code)
		case stakeMax.Cmp(s.cfg.StakeMax) > 0:
			return nil, invalid("the most stake of %s is above %s, the most of the service", code, s.cfg.StakeMax)
		case stakeMin.Places() > int(c.GetDecimals()) || stakeMax.Places() > int(c.GetDecimals()):
			return nil, invalid("the bounds of %s have more digits after the point than its %d decimals", code, c.GetDecimals())
		case c.GetIsDefault() && !c.GetEnabled():
			return nil, invalid("the default currency %s is not enabled", code)
		}
		if c.GetIsDefault() {
			defaults++
		}
		read = append(read, brandCurrency{
			currency: code, decimals: int16(c.GetDecimals()), stakeMin: stakeMin, stakeMax: stakeMax,
			enabled: c.GetEnabled(), isDefault: c.GetIsDefault(),
		})
	}
	if defaults != 1 {
		return nil, invalid("exactly one currency is the default, %d are", defaults)
	}
	return read, nil
}
