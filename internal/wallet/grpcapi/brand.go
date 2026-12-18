package grpcapi

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
	"github.com/MoloF/pocketbook/pkg/pagetoken"
)

// Themes are the palettes of design tokens a brand may name. A new one comes
// with a commit that adds its tokens and their contrast check; the database
// keeps the name only.
var Themes = []string{"nord", "solar"}

// The limits of the settings' fields, as the tables hold them.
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

// GetBrand returns a brand's settings; a brand without them gets the
// configuration's, at version 0.
func (s *Server) GetBrand(ctx context.Context, req *walletv1.GetBrandRequest) (*walletv1.GetBrandResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	brand, err := s.wallet.GetBrand(ctx, ids.BrandID{UUID: brandID})
	if err != nil {
		return nil, s.failure(ctx, "GetBrand", err)
	}
	return &walletv1.GetBrandResponse{Brand: brandProto(brand)}, nil
}

// GetPublicBrand returns what a brand's site shows of its settings, the
// brand found by its domain: no version, and only the enabled currencies. A
// domain no brand has is NOT_FOUND.
func (s *Server) GetPublicBrand(ctx context.Context, req *walletv1.GetPublicBrandRequest) (*walletv1.GetPublicBrandResponse, error) {
	if !validDomain(req.GetDomain()) {
		return nil, status.Error(codes.NotFound, "no brand has this domain")
	}
	brand, err := s.wallet.GetPublicBrand(ctx, req.GetDomain())
	if err != nil {
		return nil, s.failure(ctx, "GetPublicBrand", err)
	}
	full := brandProto(brand)
	return &walletv1.GetPublicBrandResponse{Brand: &walletv1.PublicBrand{
		BrandId: full.GetBrandId(), Name: full.GetName(), Domain: full.GetDomain(), Region: full.GetRegion(),
		Locale: full.GetLocale(), Theme: full.GetTheme(), Operator: full.GetOperator(), License: full.GetLicense(),
		AcceptHigherOdds: full.GetAcceptHigherOdds(), Currencies: full.GetCurrencies(),
	}}, nil
}

// ListBrands returns the brands with settings by id, a page at a time.
func (s *Server) ListBrands(ctx context.Context, req *walletv1.ListBrandsRequest) (*walletv1.ListBrandsResponse, error) {
	size, err := pageSizeOf(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	var after ids.BrandID
	if token := req.GetPageToken(); token != "" {
		id, err := pagetoken.DecodeID(token)
		if err != nil {
			return nil, invalid("page_token %q is not one ListBrands gave", token)
		}
		after = ids.BrandID{UUID: id}
	}
	// One more than the page tells whether another follows.
	brands, err := s.wallet.ListBrands(ctx, after, size+1)
	if err != nil {
		return nil, s.failure(ctx, "ListBrands", err)
	}
	response := &walletv1.ListBrandsResponse{}
	if len(brands) > int(size) {
		brands = brands[:size]
		response.NextPageToken = pagetoken.EncodeID(brands[len(brands)-1].ID.UUID)
	}
	for _, brand := range brands {
		response.Brands = append(response.Brands, &walletv1.BrandSummary{BrandId: brand.ID.String(), Name: brand.Name, Domain: brand.Domain})
	}
	return response, nil
}

// UpdateBrand writes a brand's settings from the version the caller read and
// answers them as they are now. A version that is gone is ABORTED
// STALE_VERSION, another brand's domain ALREADY_EXISTS DOMAIN_TAKEN, and
// settings that break a rule INVALID_ARGUMENT.
func (s *Server) UpdateBrand(ctx context.Context, req *walletv1.UpdateBrandRequest) (*walletv1.UpdateBrandResponse, error) {
	brandID, err := parseID("brand_id", req.GetBrandId())
	if err != nil {
		return nil, err
	}
	if req.GetVersion() < 0 {
		return nil, invalid("version %d is negative", req.GetVersion())
	}
	brand, err := s.readBrand(ids.BrandID{UUID: brandID}, req.GetBrand())
	if err != nil {
		return nil, err
	}
	if err := s.wallet.UpdateBrand(ctx, brand, req.GetVersion()); err != nil {
		return nil, s.failure(ctx, "UpdateBrand", err)
	}
	answer, err := s.GetBrand(ctx, &walletv1.GetBrandRequest{BrandId: brandID.String()})
	if err != nil {
		return nil, err
	}
	return &walletv1.UpdateBrandResponse{Brand: answer.GetBrand()}, nil
}

// readBrand reads the settings an UpdateBrand carries: the fields first,
// then the currencies.
func (s *Server) readBrand(brandID ids.BrandID, b *walletv1.Brand) (betting.Brand, error) {
	if err := checkBrandFields(b); err != nil {
		return betting.Brand{}, err
	}
	currencies, err := s.readBrandCurrencies(b.GetCurrencies())
	if err != nil {
		return betting.Brand{}, err
	}
	return betting.Brand{
		ID: brandID, Name: b.GetName(), Domain: b.GetDomain(), Region: b.GetRegion(), Locale: b.GetLocale(),
		Theme: b.GetTheme(), Operator: b.GetOperator(), License: b.GetLicense(), AcceptHigherOdds: b.GetAcceptHigherOdds(),
		Currencies: currencies,
	}, nil
}

func checkBrandFields(b *walletv1.Brand) error {
	for _, field := range []struct {
		name, value string
		longest     int
	}{
		{"name", b.GetName(), maxBrandName},
		{"region", b.GetRegion(), maxBrandRegion},
		{"operator", b.GetOperator(), maxBrandOperator},
		{"license", b.GetLicense(), maxBrandLicense},
	} {
		if field.value == "" || len(field.value) > field.longest || !betting.Storable(field.value) {
			return invalid("%s must be 1 to %d bytes of text", field.name, field.longest)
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

// readBrandCurrencies reads the settings' currencies: each one the service
// takes, once; exactly one the default, and enabled.
func (s *Server) readBrandCurrencies(given []*walletv1.BrandCurrency) ([]betting.BrandCurrency, error) {
	if len(given) == 0 {
		return nil, invalid("a brand has one currency at least")
	}
	var (
		read     []betting.BrandCurrency
		defaults int
	)
	for _, c := range given {
		code := c.GetCurrency()
		if !slices.Contains(s.cfg.Currencies, code) {
			return nil, invalid("currency %q is not one of %s", code, strings.Join(s.cfg.Currencies, ", "))
		}
		if slices.ContainsFunc(read, func(r betting.BrandCurrency) bool { return r.Currency == code }) {
			return nil, invalid("currency %q is named twice", code)
		}
		currency, err := s.readBrandCurrency(c)
		if err != nil {
			return nil, err
		}
		if currency.IsDefault {
			defaults++
		}
		read = append(read, currency)
	}
	if defaults != 1 {
		return nil, invalid("exactly one currency is the default, %d are", defaults)
	}
	return read, nil
}

// readBrandCurrency reads one currency of the settings: its decimals 0 to 18;
// its bounds above zero, the least not above the most, the most not above
// the service's, and no more digits after the point than the currency has.
//
// The service's most keeps a payout's bound: a payout is at most
// WALLET_STAKE_MAX times FEED_RAW_ODDS_MAX, which numeric(36,18) holds. A
// brand that took larger stakes could win a payout no column fits, and its
// bet would stay in the hold.
func (s *Server) readBrandCurrency(c *walletv1.BrandCurrency) (betting.BrandCurrency, error) {
	code := c.GetCurrency()
	if c.GetDecimals() < 0 || c.GetDecimals() > maxBrandDecimals {
		return betting.BrandCurrency{}, invalid("the decimals of %s must be 0 to %d", code, maxBrandDecimals)
	}
	stakeMin, errMin := money.Parse(c.GetStakeMin())
	stakeMax, errMax := money.Parse(c.GetStakeMax())
	switch {
	case errMin != nil || errMax != nil:
		return betting.BrandCurrency{}, invalid("the bounds of %s are not decimal numbers", code)
	case stakeMin.Sign() <= 0:
		return betting.BrandCurrency{}, invalid("the least stake of %s must be above zero", code)
	case stakeMin.Cmp(stakeMax) > 0:
		return betting.BrandCurrency{}, invalid("the least stake of %s is above the most", code)
	case stakeMax.Cmp(s.cfg.StakeMax) > 0:
		return betting.BrandCurrency{}, invalid("the most stake of %s is above %s, the most of the service", code, s.cfg.StakeMax)
	case stakeMin.Places() > int(c.GetDecimals()) || stakeMax.Places() > int(c.GetDecimals()):
		return betting.BrandCurrency{}, invalid("the bounds of %s have more digits after the point than its %d decimals", code, c.GetDecimals())
	case c.GetIsDefault() && !c.GetEnabled():
		return betting.BrandCurrency{}, invalid("the default currency %s is not enabled", code)
	}
	return betting.BrandCurrency{
		Currency: code, Decimals: c.GetDecimals(), StakeMin: stakeMin, StakeMax: stakeMax,
		Enabled: c.GetEnabled(), IsDefault: c.GetIsDefault(),
	}, nil
}

func brandProto(b betting.Brand) *walletv1.Brand {
	brand := &walletv1.Brand{
		BrandId:          b.ID.String(),
		Name:             b.Name,
		Domain:           b.Domain,
		Region:           b.Region,
		Locale:           b.Locale,
		Theme:            b.Theme,
		Operator:         b.Operator,
		License:          b.License,
		AcceptHigherOdds: b.AcceptHigherOdds,
		Version:          b.Version,
	}
	for _, c := range b.Currencies {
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
