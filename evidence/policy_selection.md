# Alert policy selection (tune days select, held-out eval days report)

- Tune: 14 as-of days 2026-07-02 .. 2026-07-15 (10,053 episodes). Eval: 14 as-of days from 2026-07-16 (7,547 episodes).
- Per-store queues: each store gets its top N in-stock store-SKUs per as-of day. Rule comparator: rule-flagged rows first, then fewest days of cover on last week's sales, then fewest units available (not tuned).
- Value / yr = annual lost sales ($10,691,836) x caught x action rate (70%, assumed) - N x 50 stores x 365 x $2.00 handling cost per alert (assumed: ~2 minutes of manager time). Acting on an alert is assumed to prevent the episode's lost sales.
- Risk threshold restriction (risk_score >= 0.1): largest change in tune caught share across the grid 5.0%.

## Tune grid (used for selection)

| ranking | risk >= threshold only | N / store / day | lost sales caught | alerts / store / day | value / yr |
|---|---|---|---|---|---|
| revenue_at_risk | no | 4 | 10.1% | 4.0 | $608,324 |
| revenue_at_risk | yes | 4 | 10.1% | 4.0 | $607,830 |
| risk_score | no | 4 | 6.8% | 4.0 | $359,552 |
| risk_score | yes | 4 | 6.7% | 4.0 | $359,058 |
| expected_shortfall_usd | no | 4 | 11.1% | 4.0 | $687,898 |
| expected_shortfall_usd | yes | 4 | 11.1% | 4.0 | $681,857 |
| model_cover_days | no | 4 | 11.6% | 4.0 | $723,985 |
| model_cover_days | yes | 4 | 12.9% | 4.0 | $816,057 |
| rule (comparator) | no | 4 | 11.9% | 4.0 | $742,627 |
| revenue_at_risk | no | 8 | 19.0% | 8.0 | $1,129,122 |
| revenue_at_risk | yes | 8 | 18.6% | 7.6 | $1,103,340 |
| risk_score | no | 8 | 15.3% | 8.0 | $852,227 |
| risk_score | yes | 8 | 14.9% | 7.6 | $826,446 |
| expected_shortfall_usd | no | 8 | 20.2% | 8.0 | $1,222,274 |
| expected_shortfall_usd | yes | 8 | 20.0% | 7.6 | $1,201,598 |
| model_cover_days | no | 8 | 20.5% | 8.0 | $1,243,463 |
| model_cover_days | yes | 8 | 22.5% | 7.6 | $1,391,248 |
| rule (comparator) | no | 8 | 20.5% | 8.0 | $1,241,167 |
| revenue_at_risk | no | 12 | 27.3% | 12.0 | $1,607,990 |
| revenue_at_risk | yes | 12 | 26.8% | 10.9 | $1,565,713 |
| risk_score | no | 12 | 23.1% | 12.0 | $1,291,933 |
| risk_score | yes | 12 | 22.5% | 10.9 | $1,249,656 |
| expected_shortfall_usd | no | 12 | 29.5% | 12.0 | $1,769,531 |
| expected_shortfall_usd | yes | 12 | 28.6% | 10.9 | $1,705,148 |
| model_cover_days | no | 12 | 27.4% | 12.0 | $1,610,511 |
| model_cover_days | yes | 12 | 30.0% | 10.9 | $1,808,231 |
| rule (comparator) | no | 12 | 26.8% | 12.0 | $1,565,115 |
| revenue_at_risk | no | 20 | 41.0% | 20.0 | $2,336,215 |
| revenue_at_risk | yes | 20 | 39.3% | 17.0 | $2,212,343 |
| risk_score | no | 20 | 37.8% | 20.0 | $2,102,200 |
| risk_score | yes | 20 | 36.2% | 17.0 | $1,978,328 |
| expected_shortfall_usd | no | 20 | 43.2% | 20.0 | $2,502,333 |
| expected_shortfall_usd | yes | 20 | 41.1% | 17.0 | $2,348,234 |
| model_cover_days | no | 20 | 37.2% | 20.0 | $2,052,662 |
| model_cover_days | yes | 20 | 42.2% | 17.0 | $2,427,222 |
| rule (comparator) | no | 20 | 37.8% | 20.0 | $2,097,414 |

## Chosen policy

**expected_shortfall_usd, top 20 per store per day, risk-threshold restriction off**: the highest tune value ($2,502,333/yr, 43.2% caught on tune days) among the fixed candidates. The rule row is a comparator and was not a selectable policy.

## Held-out eval result of the chosen policy

| | Model (expected_shortfall_usd) | Rule |
|---|---|---|
| Lost sales flagged a lead time ahead | 47.2% | 46.1% |
| Alerts / store / day | 20.0 | 20.0 |
| Recoverable / yr (gross) | $3,531,635 | $3,448,702 |
| Handling cost / yr | $730,000 | $730,000 |
| Net value / yr | $2,801,635 | $2,718,702 |
| Model minus rule / yr | $82,933 | |

Sensitivity (ranking over every in-stock row on the eval dates, including rows that cannot be credited): model 43.4% vs rule 45.2%.

## Eval grid (for transparency, NOT used for selection)

| ranking | risk >= threshold only | N / store / day | lost sales caught | alerts / store / day | value / yr |
|---|---|---|---|---|---|
| revenue_at_risk | no | 4 | 13.8% | 4.0 | $884,635 |
| revenue_at_risk | yes | 4 | 13.8% | 3.6 | $883,967 |
| risk_score | no | 4 | 10.0% | 4.0 | $600,229 |
| risk_score | yes | 4 | 10.0% | 3.6 | $599,560 |
| expected_shortfall_usd | no | 4 | 14.5% | 4.0 | $940,366 |
| expected_shortfall_usd | yes | 4 | 14.4% | 3.6 | $930,602 |
| model_cover_days | no | 4 | 16.3% | 4.0 | $1,077,371 |
| model_cover_days | yes | 4 | 16.5% | 3.6 | $1,090,680 |
| rule (comparator) | no | 4 | 16.3% | 4.0 | $1,077,034 |
| revenue_at_risk | no | 8 | 23.8% | 8.0 | $1,486,712 |
| revenue_at_risk | yes | 8 | 23.6% | 6.7 | $1,477,412 |
| risk_score | no | 8 | 19.1% | 8.0 | $1,138,271 |
| risk_score | yes | 8 | 19.0% | 6.7 | $1,128,972 |
| expected_shortfall_usd | no | 8 | 24.7% | 8.0 | $1,557,891 |
| expected_shortfall_usd | yes | 8 | 24.5% | 6.7 | $1,540,900 |
| model_cover_days | no | 8 | 27.0% | 8.0 | $1,727,440 |
| model_cover_days | yes | 8 | 28.4% | 6.7 | $1,832,507 |
| rule (comparator) | no | 8 | 27.1% | 8.0 | $1,738,150 |
| revenue_at_risk | no | 12 | 32.0% | 12.0 | $1,956,167 |
| revenue_at_risk | yes | 12 | 31.6% | 9.5 | $1,926,756 |
| risk_score | no | 12 | 28.2% | 12.0 | $1,675,436 |
| risk_score | yes | 12 | 27.8% | 9.5 | $1,646,025 |
| expected_shortfall_usd | no | 12 | 34.0% | 12.0 | $2,107,864 |
| expected_shortfall_usd | yes | 12 | 33.3% | 9.5 | $2,054,960 |
| model_cover_days | no | 12 | 35.7% | 12.0 | $2,235,717 |
| model_cover_days | yes | 12 | 37.6% | 9.5 | $2,372,878 |
| rule (comparator) | no | 12 | 35.1% | 12.0 | $2,190,357 |
| revenue_at_risk | no | 20 | 45.2% | 20.0 | $2,653,818 |
| revenue_at_risk | yes | 20 | 43.9% | 14.4 | $2,555,447 |
| risk_score | no | 20 | 43.2% | 20.0 | $2,501,188 |
| risk_score | yes | 20 | 41.9% | 14.4 | $2,402,817 |
| expected_shortfall_usd | no | 20 | 47.2% | 20.0 | $2,801,635 |
| expected_shortfall_usd | yes | 20 | 45.6% | 14.4 | $2,686,147 |
| model_cover_days | no | 20 | 46.3% | 20.0 | $2,736,338 |
| model_cover_days | yes | 20 | 49.7% | 14.4 | $2,992,837 |
| rule (comparator) | no | 20 | 46.1% | 20.0 | $2,718,702 |

## Note (post-hoc, not used for selection)

The value formula charges handling for N x 50 stores x 365 alerts for every candidate. That includes the risk-threshold variants, which issue fewer alerts when a store has fewer than N rows above the threshold (for example 17.0 per store per day at N=20 on tune days). If handling had been charged on the alerts actually issued, the tune-day pick would have been model_cover_days with the threshold at N=20: about $2,536,722/yr vs $2,502,333/yr for expected_shortfall_usd at N=20. These figures were recomputed from the tune grid above, using alerts per store per day rounded to 0.1 (about ±$1,800). This was found after the eval results had been seen. The policy was **not** re-selected, because re-selecting now would be eval-informed. This note was added to this file by hand; notebook 02 does not write it.
