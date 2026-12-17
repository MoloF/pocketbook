// The settings of a brand as BFF gives them: the public ones on
// GET /brands/by-domain/{domain} (wallet.v1.PublicBrand, only enabled
// currencies, no version) and the whole of them on GET /admin/brand
// (wallet.v1.Brand). False, zero and empty fields are left out of the JSON.

export type BrandCurrency = {
  currency: string;
  decimals?: number;
  stake_min?: string;
  stake_max?: string;
  enabled?: boolean;
  is_default?: boolean;
};

export type Brand = {
  brand_id: string;
  name?: string;
  domain?: string;
  region?: string;
  locale?: string;
  theme?: string;
  operator?: string;
  license?: string;
  accept_higher_odds?: boolean;
  currencies?: BrandCurrency[];
  // An int64 of the contract, which JSON writes as a string; absent for 0,
  // a brand without settings of its own.
  version?: string;
};

// The token palettes; a brand that names another gets the first.
export const themes = ['nord', 'solar'];

export function themeOf(brand: Brand): string {
  return themes.includes(brand.theme ?? '') ? (brand.theme as string) : themes[0];
}

export function currenciesOf(brand: Brand): BrandCurrency[] {
  return (brand.currencies ?? []).filter((currency) => currency.enabled === true);
}

// digitsOf looks at disabled currencies too: a bet keeps the currency it
// was placed in after the brand turns that currency off.
export function digitsOf(brand: Brand, currency: string): number {
  return (brand.currencies ?? []).find((c) => c.currency === currency)?.decimals ?? 2;
}

export function localeOf(brand: Brand): string {
  return brand.locale ?? 'ru-RU';
}
