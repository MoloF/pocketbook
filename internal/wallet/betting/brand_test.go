package betting

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	walletv1 "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"
)

// The settings of a brand (DEC-100166, DEC-100175, AC-100008): its currencies
// bound its bets and its deposits; a brand without settings takes those of
// the configuration; a change from a version that is gone is refused.

// brandSettings are settings of the brand of the fixture: EUR with two
// decimals and stakes of 5 to 50, the default; USD listed and not enabled;
// USDT, which the service takes, not listed.
func brandSettings() *walletv1.Brand {
	return &walletv1.Brand{
		Name: "Brand A", Domain: "brand-a.localhost", Region: "EU", Locale: "en-IE", Theme: "nord",
		Operator: "Brand A Operations Ltd", License: "Stand licence A-0001", AcceptHigherOdds: true,
		Currencies: []*walletv1.BrandCurrency{
			{Currency: "EUR", Decimals: 2, StakeMin: "5", StakeMax: "50", Enabled: true, IsDefault: true},
			{Currency: "USD", Decimals: 2, StakeMin: "1", StakeMax: "1000", Enabled: false},
		},
	}
}

// setBrand creates the settings of the brand of the fixture, version 1.
func (f *fixture) setBrand(settings *walletv1.Brand) *walletv1.Brand {
	f.t.Helper()
	response, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: f.brand.String(), Brand: settings, Version: 0})
	if err != nil {
		f.t.Fatal(err)
	}
	return response.GetBrand()
}

// reasonOf is the reason in the ErrorInfo of an error of the API.
func reasonOf(err error) string {
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info.GetReason()
		}
	}
	return ""
}

// The bounds of a stake are the currency's of the brand when the brand has
// settings, and those of the configuration (1 to 1000) never: a stake the
// configuration takes and the brand does not is LIMIT_EXCEEDED. A currency
// the brand has not enabled, listed or not, and a stake with more digits
// after the point than the currency has are INVALID_ARGUMENT, and nothing is
// stored for them.
func TestTheCurrencyOfTheBrandBoundsTheBet(t *testing.T) {
	f := newFixture(t)
	f.deposit(f.player, "EUR", "500")
	f.setBrand(brandSettings())

	for _, tt := range []struct {
		name, currency, stake string
		// want is "accepted", the code of a refusal, or the code of an error.
		want string
	}{
		{name: "the least stake", currency: "EUR", stake: "5", want: "accepted"},
		{name: "the most stake", currency: "EUR", stake: "50", want: "accepted"},
		{name: "two decimals with a trailing zero", currency: "EUR", stake: "10.50", want: "accepted"},
		{name: "below the least", currency: "EUR", stake: "4.99", want: "PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"},
		{name: "above the most", currency: "EUR", stake: "50.01", want: "PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"},
		{name: "within the configuration, above the brand", currency: "EUR", stake: "60", want: "PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"},
		{name: "more decimals than the currency has", currency: "EUR", stake: "10.555", want: codes.InvalidArgument.String()},
		{name: "a currency the brand has not enabled", currency: "USD", stake: "10", want: codes.InvalidArgument.String()},
		{name: "a currency the brand has not listed", currency: "USDT", stake: "10", want: codes.InvalidArgument.String()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request()
			req.Currency, req.Stake = tt.currency, tt.stake
			before := f.written()
			response, err := f.place(req)
			got := status.Code(err).String()
			switch {
			case err != nil:
			case response.GetAccepted() != nil:
				got = "accepted"
			default:
				got = response.GetRejected().GetCode().String()
			}
			if got != tt.want {
				t.Fatalf("the bet of %s %s got %s, want %s", tt.stake, tt.currency, got, tt.want)
			}
			if err != nil && f.written() != before {
				t.Errorf("a request refused as INVALID_ARGUMENT wrote %+v, want nothing over %+v", f.written(), before)
			}
		})
	}
}

// A deposit of a brand with settings takes only an enabled currency and an
// amount within its decimals; its bounds are those of a stake and do not
// bound a deposit.
func TestTheCurrencyOfTheBrandBoundsTheDeposit(t *testing.T) {
	f := newFixture(t)
	f.setBrand(brandSettings())
	for _, tt := range []struct {
		name, currency, amount string
		want                   codes.Code
	}{
		{name: "an enabled currency above the most stake", currency: "EUR", amount: "500.5", want: codes.OK},
		{name: "an enabled currency below the least stake", currency: "EUR", amount: "1", want: codes.OK},
		{name: "more decimals than the currency has", currency: "EUR", amount: "10.555", want: codes.InvalidArgument},
		{name: "a currency the brand has not enabled", currency: "USD", amount: "10", want: codes.InvalidArgument},
		{name: "a currency the brand has not listed", currency: "USDT", amount: "10", want: codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.client.Deposit(f.ctx, &walletv1.DepositRequest{
				BrandId: f.brand.String(), PlayerId: f.player.String(),
				IdempotencyKey: uuid.Must(uuid.NewV7()).String(), Amount: tt.amount, Currency: tt.currency,
			})
			if status.Code(err) != tt.want {
				t.Errorf("the deposit got %v, want %s", err, tt.want)
			}
		})
	}
}

// A brand without settings bets in every currency of the configuration,
// within its bounds, with any digits the ledger keeps: as before the
// settings came.
func TestABrandWithoutSettingsTakesTheConfiguration(t *testing.T) {
	f := newFixture(t)
	// Another brand has settings: they bound none of the bets of this one.
	other := uuid.Must(uuid.NewV7())
	if _, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: other.String(), Brand: brandSettings()}); err != nil {
		t.Fatal(err)
	}
	f.deposit(f.player, "USDT", "1000")
	for _, tt := range []struct {
		name, currency, stake, want string
	}{
		{name: "the most of the configuration", currency: "USD", stake: "1000", want: "accepted"},
		{name: "the least of the configuration", currency: "USD", stake: "1", want: "accepted"},
		{name: "eighteen decimals", currency: "USDT", stake: "1.123456789012345678", want: "accepted"},
		{name: "above the configuration", currency: "USD", stake: "1000.5", want: "PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"},
		{name: "below the configuration", currency: "USD", stake: "0.5", want: "PLACE_BET_REJECTION_CODE_LIMIT_EXCEEDED"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.want == "accepted" {
				f.deposit(f.player, tt.currency, "1000")
			}
			req := f.request()
			req.Currency, req.Stake = tt.currency, tt.stake
			response, err := f.place(req)
			if err != nil {
				t.Fatal(err)
			}
			got := "accepted"
			if response.GetAccepted() == nil {
				got = response.GetRejected().GetCode().String()
			}
			if got != tt.want {
				t.Errorf("the bet of %s %s got %s, want %s", tt.stake, tt.currency, got, tt.want)
			}
		})
	}

	brand, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{BrandId: f.brand.String()})
	if err != nil {
		t.Fatal(err)
	}
	if b := brand.GetBrand(); b.GetVersion() != 0 || len(b.GetCurrencies()) != 3 || b.GetCurrencies()[0].GetStakeMax() != "1000" || !b.GetCurrencies()[0].GetIsDefault() {
		t.Errorf("the brand without settings reads %v, want the configuration at version 0", b)
	}
}

// UpdateBrand with version 0 creates the settings at version 1; a change
// from the version read gives the next one; a version that is gone, a 0 for
// a brand with settings among them, is ABORTED STALE_VERSION and changes
// nothing; a domain of another brand, whatever its case, is ALREADY_EXISTS
// DOMAIN_TAKEN. GetBrand finds the brand by its domain in any case.
func TestTheSettingsOfABrandHaveVersions(t *testing.T) {
	f := newFixture(t)
	created := f.setBrand(brandSettings())
	if created.GetVersion() != 1 || created.GetBrandId() != f.brand.String() || len(created.GetCurrencies()) != 2 {
		t.Fatalf("created %v, want version 1 with two currencies", created)
	}

	changed := brandSettings()
	changed.Name, changed.Theme = "Brand A2", "solar"
	response, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: f.brand.String(), Brand: changed, Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := response.GetBrand(); got.GetVersion() != 2 || got.GetName() != "Brand A2" || got.GetTheme() != "solar" {
		t.Fatalf("changed %v, want version 2 named Brand A2 in solar", got)
	}

	for _, stale := range []int64{0, 1, 5} {
		again := brandSettings()
		again.Name = "Brand A3"
		_, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: f.brand.String(), Brand: again, Version: stale})
		if status.Code(err) != codes.Aborted || reasonOf(err) != ReasonStaleVersion {
			t.Errorf("a change from version %d got %v, want ABORTED %s", stale, err, ReasonStaleVersion)
		}
	}
	read, err := f.client.GetPublicBrand(f.ctx, &walletv1.GetPublicBrandRequest{Domain: "BRAND-A.localhost"})
	if err != nil {
		t.Fatal(err)
	}
	// The public view: the settings of version 2 without the version and
	// without USD, which the brand has not enabled.
	want := &walletv1.PublicBrand{
		BrandId: f.brand.String(), Name: "Brand A2", Domain: "brand-a.localhost", Region: "EU", Locale: "en-IE", Theme: "solar",
		Operator: "Brand A Operations Ltd", License: "Stand licence A-0001", AcceptHigherOdds: true,
		Currencies: []*walletv1.BrandCurrency{{Currency: "EUR", Decimals: 2, StakeMin: "5", StakeMax: "50", Enabled: true, IsDefault: true}},
	}
	if !proto.Equal(read.GetBrand(), want) {
		t.Errorf("read by its domain %v, want %v", read.GetBrand(), want)
	}

	other := brandSettings()
	other.Domain = "Brand-A.localhost"
	_, err = f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: uuid.Must(uuid.NewV7()).String(), Brand: other})
	if status.Code(err) != codes.AlreadyExists || reasonOf(err) != ReasonDomainTaken {
		t.Errorf("another brand with the domain got %v, want ALREADY_EXISTS %s", err, ReasonDomainTaken)
	}
	for _, domain := range []string{"brand-z.localhost", "brand-a.localhost:8000", ""} {
		if _, err := f.client.GetPublicBrand(f.ctx, &walletv1.GetPublicBrandRequest{Domain: domain}); status.Code(err) != codes.NotFound {
			t.Errorf("the domain %q got %v, want NOT_FOUND", domain, err)
		}
	}
	if _, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("GetBrand without a brand got %v, want INVALID_ARGUMENT", err)
	}
}

// Settings that break a rule are INVALID_ARGUMENT before anything is
// written.
func TestSettingsThatBreakARuleAreRefused(t *testing.T) {
	f := newFixture(t)
	for _, tt := range []struct {
		name   string
		change func(*walletv1.Brand)
	}{
		{name: "two defaults", change: func(b *walletv1.Brand) { b.Currencies[1].IsDefault, b.Currencies[1].Enabled = true, true }},
		{name: "no default", change: func(b *walletv1.Brand) { b.Currencies[0].IsDefault = false }},
		{name: "a default not enabled", change: func(b *walletv1.Brand) { b.Currencies[0].Enabled = false }},
		{name: "the least above the most", change: func(b *walletv1.Brand) { b.Currencies[0].StakeMin = "60" }},
		{name: "a least stake of zero", change: func(b *walletv1.Brand) { b.Currencies[0].StakeMin = "0" }},
		{name: "a bound beyond the decimals", change: func(b *walletv1.Brand) { b.Currencies[0].StakeMin = "5.001" }},
		{name: "the most beyond the decimals", change: func(b *walletv1.Brand) { b.Currencies[0].StakeMax = "50.001" }},
		// A payout is bounded by the most stake of the service times the
		// most odds of the feed, which numeric(36,18) holds (PR-100398).
		{name: "a most stake above the most of the service", change: func(b *walletv1.Brand) { b.Currencies[1].StakeMax = "1000.01" }},
		{name: "nineteen decimals", change: func(b *walletv1.Brand) { b.Currencies[0].Decimals = 19 }},
		{name: "negative decimals", change: func(b *walletv1.Brand) { b.Currencies[0].Decimals = -1 }},
		{name: "a currency the service does not take", change: func(b *walletv1.Brand) { b.Currencies[1].Currency = "GBP" }},
		{name: "a currency twice", change: func(b *walletv1.Brand) { b.Currencies[1].Currency = "EUR" }},
		{name: "no currency", change: func(b *walletv1.Brand) { b.Currencies = nil }},
		{name: "a theme with no palette", change: func(b *walletv1.Brand) { b.Theme = "neon" }},
		{name: "a domain with a port", change: func(b *walletv1.Brand) { b.Domain = "brand-a.localhost:8000" }},
		{name: "no name", change: func(b *walletv1.Brand) { b.Name = "" }},
		{name: "a locale that is none", change: func(b *walletv1.Brand) { b.Locale = "english" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			settings := brandSettings()
			tt.change(settings)
			_, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: f.brand.String(), Brand: settings})
			if status.Code(err) != codes.InvalidArgument {
				t.Errorf("got %v, want INVALID_ARGUMENT", err)
			}
			if n := f.count(`SELECT count(*) FROM wallet.brands`); n != 0 {
				t.Errorf("%d brands written, want none", n)
			}
		})
	}
}

// The tables of the settings refuse a wrong row whoever writes it: the
// decimals 0 to 18, the least stake above zero and not above the most, the
// bounds within the decimals, one default a brand and enabled, a domain of
// one brand whatever its case (RULE-CONSTRAINTS-BEFORE-LOCKS).
func TestTheTablesOfTheSettingsRefuseAWrongRow(t *testing.T) {
	f := newFixture(t)
	f.setBrand(brandSettings())
	brand := f.brand
	for _, tt := range []struct{ name, statement string }{
		{name: "nineteen decimals", statement: `UPDATE wallet.brand_currencies SET decimals = 19 WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "negative decimals", statement: `UPDATE wallet.brand_currencies SET decimals = -1 WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "the least above the most", statement: `UPDATE wallet.brand_currencies SET stake_min = 51 WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "a least stake of zero", statement: `UPDATE wallet.brand_currencies SET stake_min = 0 WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "a bound beyond the decimals", statement: `UPDATE wallet.brand_currencies SET stake_max = 49.999 WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "a second default", statement: `UPDATE wallet.brand_currencies SET is_default = true, enabled = true WHERE brand_id = $1 AND currency = 'USD'`},
		{name: "a default not enabled", statement: `UPDATE wallet.brand_currencies SET enabled = false WHERE brand_id = $1 AND currency = 'EUR'`},
		{name: "the domain of the brand in another case", statement: `INSERT INTO wallet.brands (id, name, domain, region, locale, theme, operator, license, accept_higher_odds, version)
			SELECT '` + uuid.Must(uuid.NewV7()).String() + `', 'Copy', upper(domain), region, locale, theme, operator, license, false, 1 FROM wallet.brands WHERE id = $1`},
		{name: "version 0", statement: `UPDATE wallet.brands SET version = 0 WHERE id = $1`},
		{name: "a domain with a port", statement: `UPDATE wallet.brands SET domain = 'brand-a.localhost:8000' WHERE id = $1`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.pool.Exec(f.ctx, tt.statement, brand); err == nil {
				t.Error("the table let the row in")
			}
		})
	}
}

// Settings at the edges of the rules are taken, by the service and by the
// tables alike: the least stake equal to the most, bounds with exactly the
// decimals of the currency, a currency without decimals and one with 18,
// the most stake of the service, 1000, as the most of a currency.
// They read back as they were written, and a stake at the edge is taken.
func TestSettingsAtTheEdgesOfTheRulesAreTaken(t *testing.T) {
	f := newFixture(t)
	settings := brandSettings()
	settings.Currencies = []*walletv1.BrandCurrency{
		{Currency: "EUR", Decimals: 2, StakeMin: "0.01", StakeMax: "49.99", Enabled: true, IsDefault: true},
		{Currency: "USD", Decimals: 0, StakeMin: "7", StakeMax: "7", Enabled: true},
		{Currency: "USDT", Decimals: 18, StakeMin: "0.000000000000000001", StakeMax: "1000", Enabled: true},
	}
	created := f.setBrand(settings)
	for i, c := range created.GetCurrencies() {
		want := map[string]*walletv1.BrandCurrency{}
		for _, w := range settings.GetCurrencies() {
			want[w.GetCurrency()] = w
		}
		w := want[c.GetCurrency()]
		if w == nil || c.GetDecimals() != w.GetDecimals() || c.GetStakeMin() != w.GetStakeMin() || c.GetStakeMax() != w.GetStakeMax() {
			t.Errorf("currency %d reads %v, want %v", i, c, w)
		}
	}
	for _, tt := range []struct{ currency, stake string }{{"USD", "7"}, {"EUR", "49.99"}, {"EUR", "0.01"}} {
		f.deposit(f.player, tt.currency, "100")
		req := f.request()
		req.Currency, req.Stake = tt.currency, tt.stake
		response, err := f.place(req)
		if err != nil || response.GetAccepted() == nil {
			t.Errorf("the bet of %s %s got %v, %v; want it accepted", tt.stake, tt.currency, response.GetRejected(), err)
		}
	}
	if _, err := f.pool.Exec(f.ctx, `UPDATE wallet.brand_currencies SET stake_min = stake_max WHERE brand_id = $1 AND currency = 'EUR'`, f.brand); err != nil {
		t.Errorf("the table refused the least stake equal to the most: %v", err)
	}
}

// ListBrands lists the brands with settings by id, a page at a time: none
// before any brand has them, and never a brand GetBrand only read.
func TestListBrands(t *testing.T) {
	f := newFixture(t)
	if _, err := f.client.GetBrand(f.ctx, &walletv1.GetBrandRequest{BrandId: f.brand.String()}); err != nil {
		t.Fatal(err)
	}
	if brands, pages := f.listBrands(0); len(brands) != 0 || !slices.Equal(pages, []int{0}) {
		t.Fatalf("an empty table lists %v in pages %v, want one empty page", brands, pages)
	}

	var want []*walletv1.BrandSummary
	for i := range 5 {
		summary := &walletv1.BrandSummary{BrandId: uuid.Must(uuid.NewV7()).String(), Name: fmt.Sprintf("Brand %d", i), Domain: fmt.Sprintf("brand-%d.localhost", i)}
		settings := brandSettings()
		settings.Name, settings.Domain = summary.GetName(), summary.GetDomain()
		if _, err := f.client.UpdateBrand(f.ctx, &walletv1.UpdateBrandRequest{BrandId: summary.GetBrandId(), Brand: settings}); err != nil {
			t.Fatal(err)
		}
		want = append(want, summary)
	}
	slices.SortFunc(want, func(a, b *walletv1.BrandSummary) int { return strings.Compare(a.GetBrandId(), b.GetBrandId()) })

	for _, tt := range []struct {
		name  string
		size  int32
		pages []int
	}{
		{name: "the default size", size: 0, pages: []int{5}},
		{name: "pages of two", size: 2, pages: []int{2, 2, 1}},
		{name: "a page of all", size: 5, pages: []int{5}},
		{name: "above the most", size: 1000, pages: []int{5}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			brands, pages := f.listBrands(tt.size)
			if !slices.EqualFunc(brands, want, func(a, b *walletv1.BrandSummary) bool { return proto.Equal(a, b) }) || !slices.Equal(pages, tt.pages) {
				t.Errorf("listed %v in pages %v, want %v in pages %v", brands, pages, want, tt.pages)
			}
		})
	}

	for _, tt := range []struct {
		name string
		req  *walletv1.ListBrandsRequest
	}{
		{name: "a negative size", req: &walletv1.ListBrandsRequest{PageSize: -1}},
		{name: "a token it never gave", req: &walletv1.ListBrandsRequest{PageToken: "nonsense"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := f.client.ListBrands(f.ctx, tt.req); status.Code(err) != codes.InvalidArgument {
				t.Errorf("got %v, want INVALID_ARGUMENT", err)
			}
		})
	}
}

// listBrands reads ListBrands page by page, and returns the brands and the
// length of each page.
func (f *fixture) listBrands(size int32) (brands []*walletv1.BrandSummary, pages []int) {
	f.t.Helper()
	token := ""
	for len(pages) < 10 {
		response, err := f.client.ListBrands(f.ctx, &walletv1.ListBrandsRequest{PageSize: size, PageToken: token})
		if err != nil {
			f.t.Fatal(err)
		}
		brands = append(brands, response.GetBrands()...)
		pages = append(pages, len(response.GetBrands()))
		if token = response.GetNextPageToken(); token == "" {
			break
		}
	}
	return brands, pages
}
