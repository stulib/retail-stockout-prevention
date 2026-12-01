# Databricks App evidence

- name: `freshmart-replenishment`
- app status: `RUNNING` — App has status: App is running
- compute status: `ACTIVE`
- active deployment: `01f1eda4174a1586a4f344b3f69538a7` (SUCCEEDED)
- resources: ['database', 'sql-warehouse', 'genie-space']
- user API scopes (OBO): ['dashboards.genie', 'iam.access-control:read', 'iam.current-user:read']

## Alert queue query (West / Beverages): 101 rows in 291 ms

- `S008-P0278-20260730` Beverages item 0278 @ FreshMart #8: risk 1.00, order 96, last action None
  > Item 0278 at FreshMart #8 has only 2 units on hand and nothing inbound within the 3-day lead time, which gives just 0.2 days of cover at the forecast rate of 8.8 units/day. Demand is forecast well above last week's 5.4 units/day, with temperatures reaching 100F, so the shelf will likely empty long before the next delivery, putting about $94 in revenue at risk.

Action: Place the suggested order of 96 units (4 cases of 24) now, and ask the supplier to expedite it if possible.
- `S012-P0395-20260730` Beverages item 0395 @ FreshMart #12: risk 1.00, order 192, last action None
  > Item 0395 has only 4 units on hand (about 0.3 days of cover) against a 5-day supplier lead time, with nothing inbound and one late or overdue shipment already on record. Forecast demand is 14.5 units/day, up from 12.6 units/day sold last week, and temperatures reaching 100F are likely adding to the pace, so the shelf will empty well before the next delivery.

Action: Approve the suggested order of 192 units (16 cases of 12) now, and ask the supplier to confirm the overdue shipment's arrival date and expedite it if possible.
- `S012-P0373-20260730` Beverages item 0373 @ FreshMart #12: risk 0.98, order 288, last action None
  > Item 0373 has 132 units on hand, which is 4.2 days of cover at the forecast 31.7 units/day, shorter than the 5-day supplier lead time. With no inbound units within lead time, forecast demand above last week's 28.4 units/day, and highs up to 100F, it will likely sell out before the next delivery and put $86 of revenue at risk.

Action: Place the suggested order of 288 units (12 cases of 24) today so the replenishment arrives as early as possible.
## Pre-run cleanup of earlier smoke rows

Deleted 0 row(s) with actor `smoke.test@freshmart.example`: []

## KPI header (baseline)

`{'at_risk': 1000, 'revenue_at_risk': 19568.96760871386, 'actioned_pct': 0.009}`

## Write-back

- approve `S008-P0278-20260730` → action_id 61; re-read last_action = `approve`
- adjust `S012-P0395-20260730` qty 204 (suggested 192) → action_id 62; re-read last_action = `adjust`, last_qty = `204`
- KPI header after write-back: `{'at_risk': 1000, 'revenue_at_risk': 19568.96760871386, 'actioned_pct': 0.011}`

## Smoke cleanup

- inserted action_ids: [61, 62]
- deleted action_ids (scoped to actor `smoke.test@freshmart.example`): [61, 62]
- KPI header after cleanup: `{'at_risk': 1000, 'revenue_at_risk': 19568.96760871386, 'actioned_pct': 0.009}` (matches baseline: True)

## Ask FreshMart (Genie, as the deploying user, 28 s)

**Answer:** The **West** stores with the most **Beverages** replenishment alerts are shown below; because of ties, the results include **7 stores** ranked within the top 5.

- **FreshMart #12** — **11 alerts**
- **FreshMart #20** — **10 alerts**
- **FreshMart #4** — **10 alerts**
- **FreshMart #40** — **10 alerts**
- **FreshMart #16** — **9 alerts**

The cutoff for the top 5 rank is **9 alerts**, which is why multiple stores are tied at that level.

```sql
WITH store_alert_counts AS (
  SELECT
    replenishment_alerts.store_id,
    replenishment_alerts.store_name,
    COUNT(replenishment_alerts.alert_id) AS alert_count
  FROM `<catalog>`.`gold`.`replenishment_alerts`
  WHERE replenishment_alerts.region = 'West'
    AND replenishment_alerts.category = 'Beverages'
    AND replenishment_alerts.store_id IS NOT NULL
    AND replenishment_alerts.store_name IS NOT NULL
    AND replenishment_alerts.alert_id IS NOT NULL
  GROUP BY replenishment_alerts.store_id, replenishment_alerts.store_name
), ranked_stores AS (
  SELECT
    store_alert_counts.store_id,
    store_alert_counts.store_name,
    store_alert_counts.alert_count,
    RANK() OVER (ORDER BY store_alert_counts.alert_count DESC) AS store_rank
  FROM store_alert_counts
)
SELECT
  ranked_stores.store_id,
  ranked_stores.store_name,
  ranked_stores.alert_count
FROM ranked_stores
WHERE ranked_stores.store_rank <= 5
ORDER BY ranked_stores.alert_count DESC, ranked_stores.store_name ASC;
```

rows: `[['S012', 'FreshMart #12', '11'], ['S020', 'FreshMart #20', '10'], ['S004', 'FreshMart #4', '10'], ['S040', 'FreshMart #40', '10'], ['S016', 'FreshMart #16', '9']]`

> Annotation (added by hand after the smoke run): Genie returned 7 rows because of tied ranks, as its answer says, but `scripts/app_smoke.py` records only the first 5 (`ans['rows'][:5]`). The rows above are truncated, not inconsistent with the answer.
