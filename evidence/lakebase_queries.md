# Lakebase evidence

Synced table `gold.replenishment_alerts` → Postgres `freshmart.ops.replenishment_alerts_synced` (snapshot, PK `alert_id`): 1000 rows, matching gold (1000).

## Read latency (app query, Lakebase Postgres)

| filter | rows | ms |
|---|---|---|
| all | 1000 | 211.0 |
| West | 240 | 113.5 |
| Northeast | 260 | 110.9 |

## Write-back round trip

Wrote 10 actions; latest-wins verified for `S015-P0008-20260730` (approve → adjust 48).
Invalid actions (`delete`, `adjust` with qty 0) were rejected before any write.

## Lakehouse view of Lakebase actions (`gold.alert_action_kpis`)

Actions are copied from Lakebase `app.alert_actions` into Delta `gold.alert_actions` (no UC database catalog on this workspace).

| as_of_date   | region    |   alerts |   actioned |   approved_or_adjusted |   minutes_to_action |   revenue_protected |
|:-------------|:----------|---------:|-----------:|-----------------------:|--------------------:|--------------------:|
| 2026-07-30   | Midwest   |      240 |          4 |                      4 |             9.65    |             749.174 |
| 2026-07-30   | Northeast |      260 |          0 |                      0 |           nan       |               0     |
| 2026-07-30   | Southeast |      260 |          3 |                      3 |             9.63889 |             664.34  |
| 2026-07-30   | West      |      240 |          2 |                      1 |             9.65    |             177.783 |
