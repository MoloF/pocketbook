package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/MoloF/pocketbook/internal/wallet/betting"
	"github.com/MoloF/pocketbook/internal/wallet/store/betdb"
	"github.com/MoloF/pocketbook/pkg/ids"
	"github.com/MoloF/pocketbook/pkg/money"
)

// brandsDomainIndex is the unique index that lets a domain belong to one
// brand only.
const brandsDomainIndex = "brands_domain_unique"

// BrandCurrency reads how the brand's settings take the currency, by the
// tables' keys and without a lock. found is false for a brand without
// settings; a currency the settings do not list comes back not enabled.
func BrandCurrency(ctx context.Context, db DB, brandID ids.BrandID, currency money.Currency) (c betting.BrandCurrency, found bool, err error) {
	row, err := queries.FindBrandCurrency(ctx, db, betdb.FindBrandCurrencyParams{BrandID: brandID.UUID, Currency: currency})
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.BrandCurrency{}, false, nil
	}
	if err != nil {
		return betting.BrandCurrency{}, false, err
	}
	return betting.BrandCurrency{
		Currency: currency,
		Decimals: row.Decimals,
		StakeMin: row.StakeMin,
		StakeMax: row.StakeMax,
		Enabled:  row.Listed && row.Enabled,
	}, true, nil
}

// GetBrand reads the brand's settings; found is false for a brand without
// them.
func GetBrand(ctx context.Context, db DB, brandID ids.BrandID) (brand betting.Brand, found bool, err error) {
	row, err := queries.GetBrand(ctx, db, brandID.UUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.Brand{}, false, nil
	}
	if err != nil {
		return betting.Brand{}, false, err
	}
	if brand, err = withCurrencies(ctx, db, row); err != nil {
		return betting.Brand{}, false, err
	}
	return brand, true, nil
}

// GetBrandByDomain reads the settings of the brand with the domain, the case
// aside; found is false when no brand has it.
func GetBrandByDomain(ctx context.Context, db DB, domain string) (brand betting.Brand, found bool, err error) {
	row, err := queries.GetBrandByDomain(ctx, db, domain)
	if errors.Is(err, pgx.ErrNoRows) {
		return betting.Brand{}, false, nil
	}
	if err != nil {
		return betting.Brand{}, false, err
	}
	if brand, err = withCurrencies(ctx, db, betdb.GetBrandRow(row)); err != nil {
		return betting.Brand{}, false, err
	}
	return brand, true, nil
}

func withCurrencies(ctx context.Context, db DB, row betdb.GetBrandRow) (betting.Brand, error) {
	currencies, err := queries.ListBrandCurrencies(ctx, db, row.ID)
	if err != nil {
		return betting.Brand{}, err
	}
	brand := betting.Brand{
		ID:               ids.BrandID{UUID: row.ID},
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
		brand.Currencies = append(brand.Currencies, betting.BrandCurrency{
			Currency:  c.Currency,
			Decimals:  c.Decimals,
			StakeMin:  c.StakeMin,
			StakeMax:  c.StakeMax,
			Enabled:   c.Enabled,
			IsDefault: c.IsDefault,
		})
	}
	return brand, nil
}

// ListBrands reads a page of the brands with settings by id, after the one
// named: their ids, names and domains.
func ListBrands(ctx context.Context, db DB, after ids.BrandID, limit int32) ([]betting.Brand, error) {
	rows, err := queries.ListBrands(ctx, db, betdb.ListBrandsParams{AfterID: after.UUID, PageSize: limit})
	if err != nil {
		return nil, err
	}
	brands := make([]betting.Brand, len(rows))
	for i, row := range rows {
		brands[i] = betting.Brand{ID: ids.BrandID{UUID: row.ID}, Name: row.Name, Domain: row.Domain}
	}
	return brands, nil
}

// WriteBrand writes the brand's settings from the version the caller read:
// version 0 creates them at version 1, any other moves that version to the
// next. The currencies are written whole. It returns betting.ErrStaleVersion
// when the version is gone, and betting.ErrDomainTaken when another brand
// has the domain.
func WriteBrand(ctx context.Context, tx pgx.Tx, brand betting.Brand, fromVersion int64) error {
	changed, err := writeBrandRow(ctx, tx, brand, fromVersion)
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == brandsDomainIndex:
		return betting.ErrDomainTaken
	case err != nil:
		return err
	case changed != 1:
		return betting.ErrStaleVersion
	}
	// The brand's row is locked by its insert or update, so two changes of
	// one brand write their currencies one after the other.
	if err := queries.DeleteBrandCurrencies(ctx, tx, brand.ID.UUID); err != nil {
		return err
	}
	for _, c := range brand.Currencies {
		err := queries.InsertBrandCurrency(ctx, tx, betdb.InsertBrandCurrencyParams{
			BrandID: brand.ID.UUID, Currency: c.Currency, Decimals: int16(c.Decimals),
			StakeMin: c.StakeMin, StakeMax: c.StakeMax, Enabled: c.Enabled, IsDefault: c.IsDefault,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func writeBrandRow(ctx context.Context, tx pgx.Tx, b betting.Brand, fromVersion int64) (changed int64, err error) {
	if fromVersion == 0 {
		return queries.InsertBrand(ctx, tx, betdb.InsertBrandParams{
			ID: b.ID.UUID, Name: b.Name, Domain: b.Domain, Region: b.Region, Locale: b.Locale, Theme: b.Theme,
			Operator: b.Operator, License: b.License, AcceptHigherOdds: b.AcceptHigherOdds,
		})
	}
	return queries.UpdateBrand(ctx, tx, betdb.UpdateBrandParams{
		ID: b.ID.UUID, Version: fromVersion, Name: b.Name, Domain: b.Domain, Region: b.Region, Locale: b.Locale,
		Theme: b.Theme, Operator: b.Operator, License: b.License, AcceptHigherOdds: b.AcceptHigherOdds,
	})
}
