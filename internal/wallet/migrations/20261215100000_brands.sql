-- +goose Up

-- The settings of a brand (DEC-100166): what its site shows, and the
-- currencies and bounds its bets and deposits are checked against. A brand
-- is an organization of the realm; its id is the id of that organization.
-- A brand without a row here takes the currencies and the bounds of the
-- configuration of the service, as before. UpdateBrand with version 0
-- creates the row at version 1 (DEC-100175); every change after it adds one
-- to the version, and a change from a version that is not the current one
-- is refused, whoever made the other.
--
-- What must not be in a table is kept out by the table itself. The theme is
-- the name of a palette of the design tokens: the list of the palettes lives
-- in the code, the column takes the form of a name.
CREATE TABLE wallet.brands (
  id                 uuid PRIMARY KEY CHECK (id <> '00000000-0000-0000-0000-000000000000'),
  name               text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 100),
  domain             text NOT NULL CHECK (octet_length(domain) BETWEEN 1 AND 253 AND domain ~ '^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$'),
  region             text NOT NULL CHECK (octet_length(region) BETWEEN 1 AND 64),
  locale             text NOT NULL CHECK (locale ~ '^[a-z]{2,3}(-[A-Z]{2})?$'),
  theme              text NOT NULL CHECK (theme ~ '^[a-z][a-z0-9-]{0,31}$'),
  operator           text NOT NULL CHECK (octet_length(operator) BETWEEN 1 AND 200),
  license            text NOT NULL CHECK (octet_length(license) BETWEEN 1 AND 200),
  accept_higher_odds boolean NOT NULL,
  version            bigint NOT NULL CHECK (version >= 1),
  updated_at         timestamptz NOT NULL DEFAULT now()
);

-- A domain names one brand, the case aside: the site finds the brand by the
-- host of the request.
CREATE UNIQUE INDEX brands_domain_unique ON wallet.brands (lower(domain));

-- The currencies of a brand. A bet or a deposit of the brand in a currency
-- it has not enabled, or with more digits after the point than the currency
-- has, is refused; a stake outside the bounds is LIMIT_EXCEEDED. The bounds
-- are amounts of the currency: above zero, the minimum not above the
-- maximum, and no more digits after the point than the currency has.
-- One currency of a brand is the default, and it is enabled.
CREATE TABLE wallet.brand_currencies (
  brand_id   uuid NOT NULL REFERENCES wallet.brands (id),
  currency   varchar(8) NOT NULL CHECK (currency <> ''),
  decimals   smallint NOT NULL CHECK (decimals BETWEEN 0 AND 18),
  stake_min  numeric(36,18) NOT NULL CHECK (stake_min > 0),
  stake_max  numeric(36,18) NOT NULL,
  enabled    boolean NOT NULL,
  is_default boolean NOT NULL,
  PRIMARY KEY (brand_id, currency),
  CONSTRAINT brand_currencies_min_not_above_max CHECK (stake_min <= stake_max),
  CONSTRAINT brand_currencies_bounds_in_decimals CHECK (stake_min = round(stake_min, decimals) AND stake_max = round(stake_max, decimals)),
  CONSTRAINT brand_currencies_default_enabled CHECK (NOT is_default OR enabled)
);

-- At most one default currency a brand; UpdateBrand asks for exactly one.
CREATE UNIQUE INDEX brand_currencies_one_default ON wallet.brand_currencies (brand_id) WHERE is_default;
