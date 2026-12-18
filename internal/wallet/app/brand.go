package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/store"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// The brands' settings are wallet-service's own: it checks the bets against
// them, and no event or projection carries them. A brand without settings
// takes the configuration's currencies and bounds.

// maxDecimals is what a currency of the configuration takes: the ledger's
// 18 digits after the point.
const maxDecimals = 18

// stakeBounds reads in tx, without a lock, how the brand takes the sum's
// currency, and checks the sum against it: a betting.ArgumentError rolls the
// transaction back and stores nothing. The sum is a stake or a deposit. A
// brand without settings takes the configuration's bounds, and its amounts
// any digits the ledger keeps.
func (w *Wallet) stakeBounds(ctx context.Context, tx pgx.Tx, brandID ids.BrandID, sum money.Money) (betting.StakeBounds, error) {
	c, found, err := store.BrandCurrency(ctx, tx, brandID, sum.Currency())
	if err != nil {
		return betting.StakeBounds{}, fmt.Errorf("read the currency of the brand: %w", err)
	}
	if !found {
		return betting.StakeBounds{Min: w.cfg.StakeMin, Max: w.cfg.StakeMax}, nil
	}
	if err := c.Take(sum.Amount()); err != nil {
		return betting.StakeBounds{}, err
	}
	return betting.StakeBounds{Min: c.StakeMin, Max: c.StakeMax}, nil
}

// GetBrand returns the brand's settings, or the configuration's for a brand
// without them.
func (w *Wallet) GetBrand(ctx context.Context, brandID ids.BrandID) (betting.Brand, error) {
	brand, found, err := store.GetBrand(ctx, w.pool, brandID)
	if err != nil {
		return betting.Brand{}, err
	}
	if !found {
		return w.configuredBrand(brandID), nil
	}
	return brand, nil
}

// configuredBrand is a brand without settings: every currency the service
// takes, enabled, with the configuration's bounds and the ledger's
// decimals, the first one the default; nothing for a site to show.
func (w *Wallet) configuredBrand(brandID ids.BrandID) betting.Brand {
	brand := betting.Brand{ID: brandID}
	for i, currency := range w.cfg.Currencies {
		brand.Currencies = append(brand.Currencies, betting.BrandCurrency{
			Currency:  currency,
			Decimals:  maxDecimals,
			StakeMin:  w.cfg.StakeMin,
			StakeMax:  w.cfg.StakeMax,
			Enabled:   true,
			IsDefault: i == 0,
		})
	}
	return brand
}

// GetPublicBrand returns what a brand's site shows of its settings: the
// brand found by its domain, the case aside, with only the currencies it
// has enabled. Which settings a guest sees is the service's rule; BFF only
// passes them on. A brand without settings has nothing to show, and is
// betting.ErrNoSuchBrand like a domain no brand has.
func (w *Wallet) GetPublicBrand(ctx context.Context, domain string) (betting.Brand, error) {
	brand, found, err := store.GetBrandByDomain(ctx, w.pool, domain)
	if err != nil {
		return betting.Brand{}, err
	}
	if !found {
		return betting.Brand{}, betting.ErrNoSuchBrand
	}
	var enabled []betting.BrandCurrency
	for _, c := range brand.Currencies {
		if c.Enabled {
			enabled = append(enabled, c)
		}
	}
	brand.Currencies = enabled
	return brand, nil
}

// ListBrands returns up to limit brands with settings by id, after the one
// named: the list root picks a brand from. A brand without settings is left
// out, as root acts only in a brand that has them.
func (w *Wallet) ListBrands(ctx context.Context, after ids.BrandID, limit int32) ([]betting.Brand, error) {
	return store.ListBrands(ctx, w.pool, after, limit)
}

// UpdateBrand writes the brand's settings from the version the caller read
// in one transaction: version 0 creates them at version 1, any other moves
// that version to the next, and the currencies are written whole. A version
// that is gone is betting.ErrStaleVersion, another brand's domain
// betting.ErrDomainTaken.
func (w *Wallet) UpdateBrand(ctx context.Context, brand betting.Brand, fromVersion int64) error {
	return pgx.BeginFunc(ctx, w.pool, func(tx pgx.Tx) error {
		return store.WriteBrand(ctx, tx, brand, fromVersion)
	})
}
