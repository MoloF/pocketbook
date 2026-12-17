---
class: decision
id: ADR-100024
title: "BFF: root, a staff role across brands, the brand named by the request"
status: accepted
date: "2026-12-17"
scope: [edge]
canon: MEC-BFF
links:
  amends: [ADR-100016]
---

# ADR-100024. BFF: root, a staff role across brands, the brand named by the request

## Context

ADR-100016 takes the brand of every request from the verified token only: `brand_id` is the id of the one organization of the user, and no path, body or header can name another (DEC-100121). The staff of stage 11 sees its own brand alone (DEC-100169). Trying the back-office, the owner asked for a member of staff who sees and does everything in every brand, and made it part 11f of RM-100001 (DEC-100192); DEC-100193 settles how it is built. For every other role ADR-100016 and DEC-100121 stand.

## Decision

**A realm role `root`, and a rule on the token.** A token is root only when `root` is the one role BFF knows in it and it names no organization. Any other token loses `root` as BFF reads it: root with `player` is that player of its brand, root with `support` that member of staff, root in an organization has no role at all. Root does all that `support`, `finance` and `admin` do, the edit of a brand included, and nothing a player does. The user `root` of the stand has that role alone, with no group, organization or email.

**Root names its brand in the query parameter `brand_id` of every brand operation**: the nine routes of the staff in its brand, from the bets to the brand's settings. BFF checks it after the rate limit: no UUID is 400; a brand whose settings `GetBrand` answers at version 0 is 404, because `UpdateBrand` at version 0 would create settings for a brand that does not exist; a failed call answers by the table of codes. Then the brand, as a canonical UUID, goes into the call as the brand of a token would. `GET /session` answers root an empty `brand_id` and the roles `[root]`.

**Any other token that names `brand_id` on a brand operation gets 403**, with its own brand too, before the rate limit and without a call.

**`GET /admin/brands`, for root alone,** lists the brands with settings by id, a page at a time, through a new `ListBrands` of wallet-service that names neither a brand nor a player.

**Every root request in a brand that passed the check leaves an INFO line `root request`**: the method and the template of the path, the operation, `brand_id`, `sub` and the status; no body, token or cookie.

**Root signs in by a code with PKCE only**, through `pocketbook-bff-staff`. The direct grant of `pocketbook-dev` denies it after the user name and before the password, in the subflow `deny root`, as it denies a player; `POST /signin` finds players alone. Its token carries no `organization` claim (Keycloak 26.8.2).

**The journal of player-service names root as `root`.** A migration widens the `CHECK` of `access_audit.actor_role`, `NOT VALID` and then `VALIDATE`, so the old rows are checked without holding a lock that stops the journal.

**The back-office keeps root's brand in the address, `?brand=<uuid>`,** sends it as `brand_id` on every brand route, and reads nothing of a brand until root picks one. BFF has no switch that turns root off.

## Rejected options

- **Root as a member of every organization.** A token with several organizations breaks the one-organization rule of ADR-100016, and root would have to join each new brand.
- **A header instead of a parameter.** The answer would need `Vary`, and a cache keyed by the address would mix brands.
- **Ignoring `brand_id` of other tokens.** A member of staff who named another brand would get 200 with the data of its own and not know it.
- **The list from the organizations of Keycloak.** Two calls of Keycloak on every request of root.
- **Root written to the journal as `admin`.** No migration, but the journal would misname the rights of who searched.
- **A switch `BFF_ROOT_ENABLED`, off by default.** About an hour; the owner chose none.
- **An "all brands" view.** 10 to 14 hours more, out of the stage (DEC-100169).

## Consequences

- Each root request in a brand reads the brand's settings with `GetBrand` for its check, before its own call.
- A brand enters root's list once it has settings, so the brands load runs give settings to are listed too (PR-100469).
- On the stand, root shares the test password `KEYCLOAK_TEST_USER_PASSWORD` with the other users.
- The staff of one brand works as before; a request of theirs that names `brand_id` is now 403.
