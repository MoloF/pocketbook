-- The settings of the two brands of the stand (DEC-100175): Brand A and
-- Brand B, the organizations brand-a and brand-b of the realm, by their ids
-- there. `make migrate`, and so `make up`, applies the file after the
-- migrations, as the role wallet over a connection of its migrations,
-- straight to PostgreSQL. A brand that has settings keeps them, its
-- currencies too: a change made through PUT /admin/brand survives the next
-- `make up`. The brand a load run makes is not here: the admin of the run
-- gives it its settings through PUT /admin/brand at the start of the run.
--
-- The names are of no real operator, and the themes are palettes of the
-- design tokens. A stake of 1 to 1000 with 2 decimals in EUR and in USD, as
-- the configuration bounds it.
WITH made AS (
  INSERT INTO wallet.brands (id, name, domain, region, locale, theme, operator, license, accept_higher_odds, version)
  VALUES
    ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa', 'Brand A', 'brand-a.localhost', 'EU', 'en-IE', 'nord',
     'Brand A Operations Ltd', 'Stand licence A-0001', true, 1),
    ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb', 'Brand B', 'brand-b.localhost', 'EU', 'de-DE', 'solar',
     'Brand B Gaming GmbH', 'Stand licence B-0001', false, 1)
  ON CONFLICT (id) DO NOTHING
  RETURNING id
)
INSERT INTO wallet.brand_currencies (brand_id, currency, decimals, stake_min, stake_max, enabled, is_default)
SELECT c.brand_id, c.currency, c.decimals, c.stake_min, c.stake_max, c.enabled, c.is_default
FROM (VALUES
  ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'::uuid, 'EUR', 2::smallint, 1::numeric, 1000::numeric, true, true),
  ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'::uuid, 'USD', 2::smallint, 1::numeric, 1000::numeric, true, false),
  ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'::uuid, 'USD', 2::smallint, 1::numeric, 1000::numeric, true, true),
  ('bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'::uuid, 'EUR', 2::smallint, 1::numeric, 1000::numeric, true, false)
) AS c (brand_id, currency, decimals, stake_min, stake_max, enabled, is_default)
JOIN made ON made.id = c.brand_id;
