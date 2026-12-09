# ADR 0007: How forecasts are scored (calibration and the Brier score)

- **Status:** Accepted (2026-12-08)
- **Decision:** A market's forecast at horizon H is its first outcome's CLOB price at the last 12-hour point at least H hours before the close, for H = 24 hours and 7 days. Only decisive resolutions count. Forecasts are scored with the Brier score against a base-rate baseline and shown as calibration buckets. Model: `fct_forecasts`; analyses: `calibration_summary`, `calibration_buckets`, `forecast_coverage`.

## Context

- Calibration asks: when the market said X%, did it happen about X% of the time?
- Price history (ADR 0006) gives every resolved market a price every 12 hours, so every market can be read at the same horizons, whether it came from the daily snapshots or the backfill.

## Definitions

- **Close:** `closedTime`, when Polymarket closed the market. It is not the scheduled end (`endDate`), which can be months off.
- **Forecast at H:** the first outcome's price at the latest 12-hour point between H and H + 12 hours before the close. A market with no point in that window has no forecast at H: it didn't exist yet, or its history has a gap there.
- **Outcome:** 1 if the first outcome won, 0 if another did.
- **Brier score:** the mean of (price − outcome)². 0 is perfect; always saying 50% scores 0.25.
- **Baseline and skill:** the baseline gives every market the same forecast, the share of first outcomes that won (p̄). Its Brier score is p̄(1 − p̄). Skill = 1 − Brier / baseline, so a score above 0 beats the baseline.
- **Calibration buckets:** 10-point price buckets. Each shows the average price next to the share that won.

## Choices and why

- **Two horizons, 24 hours and 7 days:** what the market said the day before and a week before. The 12-hour window matches the spacing of the points, so a market gives at most one forecast per horizon.
- **Splits (50/50) are left out:** there is no winner to score. Scoring them as 0.5 would reward a 50% forecast that carried no information. They were 83 of 7,392 resolutions (1.1%) at M4.
- **One side per market:** in a two-outcome market, scoring the second outcome gives the mirror image and the same Brier score. Scoring both would count every market twice.
- **Yes/No questions shown apart:** there the first outcome means "Yes"; in other markets it's an arbitrary side (a team, "Over"). A bias toward "Yes" would only show up in Yes/No questions.
- **Cross-check:** `calibration_preview` reads our own daily snapshots instead of the CLOB history. It's a smaller sample but an independent source.

## Limitations

- A market closes when its result is known, which can be long before the scheduled end. A "will X happen by June?" market that resolved Yes in March is scored 24 hours before March's close, when the answer may already have been plain. That flatters the 24-hour horizon compared with real foresight.
- Only markets with at least $1,000 traded (ADR 0003), from the daily snapshots and a year of backfill (ADR 0005).
- The 12-hour grid: a forecast can be up to 12 hours older than its horizon.
- The 7-day horizon only covers markets that traded for at least a week. `forecast_coverage` shows how many.
