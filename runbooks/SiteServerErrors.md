# SiteServerErrors

**Warning.** Dashboard: Line, realtime and site (`pocketbook-line`).

## What it means

More than 5% of the pages of the server of the site have been answered with a 5xx for two
minutes. The site renders from its catalog in memory while BFF is away and answers 503
once that catalog is older than `SITE_CATALOG_MAX_STALE`; it answers 503 above
`SITE_MAX_IN_FLIGHT` renders too, and 500 for a page that fails or outlives
`SITE_RENDER_TIMEOUT`.

## What to check

- Which status and which route: the panels of the site.
- BFF up (ServiceDown) and the age of the catalog of the site.
- `site_overloaded_total` and the renders in flight: the limit of renders.
- The delay of the event loop and the watchdog (WatchdogStall).

## What to do

- Bring BFF back, or lower the load. The site gets its catalog again on its own.
