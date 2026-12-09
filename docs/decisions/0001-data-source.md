# ADR 0001: Data source

- **Status:** Accepted (2026-11-30)
- **Decision:** Polymarket public market data (Gamma API for listings, CLOB API for price history). Kalshi data is not used.

## Context

The project needs a public REST API with nested JSON, daily change, and a real analytical question. Prediction markets fit: prices are probabilities, and resolved markets let us measure calibration.

## Options considered

| Option | Access | Terms (checked 2026-11-30) | Verdict |
|---|---|---|---|
| Polymarket | Public, no key. Keyset pagination. Published IP-based limits (Cloudflare throttling). | Terms of Use (effective 2026-08-11): personal, limited license to the site; US persons may not trade but may use content features; geographic restrictions are framed around order placement. Bans scraping the site with bots; restricts data redistribution by market-data distributors. | **Use.** Official API only, within limits, non-commercial, publish aggregates only. |
| Kalshi | Public market-data endpoints, no key. | Developer Agreement (v1.1) limits API use to members' own trading and restricts storing, aggregating and sharing API data. Data Terms of Service allow personal, non-commercial access but bar compiling databases, publishing, derivative works and analysis of the data without written consent. | **Don't use** unless Kalshi grants written permission. |
| SEC EDGAR / FRED | Public. | Government data, permissive. | Fallback. |

## Consequences

- Market-level data only. No wallet addresses or trader-level fields are stored, even though some Polymarket endpoints expose them. Profiling the live market listings (2026-11-30) found four account or wallet identifier fields (`submitted_by`, `createdBy`, `marketMakerAddress`, `resolvedBy`); the ingester drops them before anything is written.
- Raw pulls stay out of Git (`.gitignore`, a 500 KB file-size hook). Only aggregates and small, hand-checked samples are published.
- The project stays non-commercial and separate from any commercial product.
- Requests are paced: about 4 per second to the Gamma API, and at most 10 per second to the CLOB for price history (since 12-09; `/prices-history` allows 1,000 per 10 seconds). Both are far below the published limits.
- Revisit if Kalshi grants written permission (cross-venue price comparison becomes possible) or if Polymarket's terms change.

_Not legal advice; this records what the published terms say on the date checked._
