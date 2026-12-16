// The public settings of a brand, as BFF gives them on
// GET /brands/by-domain/{domain} (wallet.v1.PublicBrand). False, zero and
// empty fields are left out of the JSON.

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
  locale?: string;
  theme?: string;
  operator?: string;
  license?: string;
  accept_higher_odds?: boolean;
  currencies?: BrandCurrency[];
};

// The palettes of the tokens; a brand that names another gets the first.
export const themes = ['nord', 'solar'];

export function themeOf(brand: Brand): string {
  return themes.includes(brand.theme ?? '') ? (brand.theme as string) : themes[0];
}

export function currenciesOf(brand: Brand): BrandCurrency[] {
  return (brand.currencies ?? []).filter((currency) => currency.enabled === true);
}

export function digitsOf(brand: Brand, currency: string): number {
  return currenciesOf(brand).find((c) => c.currency === currency)?.decimals ?? 2;
}

export function localeOf(brand: Brand): string {
  return brand.locale ?? 'ru-RU';
}
