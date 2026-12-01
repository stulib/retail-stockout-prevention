# Unity Catalog lineage (system.access.table_lineage)

## Table-level lineage edges

```sql
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE (source_table_catalog = '<catalog>' OR target_table_catalog = '<catalog>')
  AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name
```

| source_table_full_name | target_table_full_name | entity_type | last_seen |
|---|---|---|---|
| <catalog>.gold.replenishment_alerts | <catalog>.gold.alert_action_kpis |  | 2026-11-30T02:09:36.415Z |
| <catalog>.gold.alert_actions_latest | <catalog>.gold.alert_action_kpis |  | 2026-11-30T02:09:36.415Z |
| <catalog>.gold.alert_actions | <catalog>.gold.alert_actions_latest |  | 2026-11-30T02:09:36.415Z |
| <catalog>.silver.products | <catalog>.gold.daily_store_sku | PIPELINE | 2026-11-30T02:11:35.878Z |
| <catalog>.silver.pos_sales | <catalog>.gold.daily_store_sku | PIPELINE | 2026-11-30T02:11:35.878Z |
| <catalog>.silver.inventory | <catalog>.gold.daily_store_sku | PIPELINE | 2026-11-30T02:11:35.878Z |
| <catalog>.silver.stores | <catalog>.gold.daily_store_sku | PIPELINE | 2026-11-30T02:11:35.878Z |
| <catalog>.silver.products | <catalog>.gold.dim_products | PIPELINE | 2026-11-30T02:11:30.885Z |
| <catalog>.gold.daily_store_sku | <catalog>.gold.kpi_daily | PIPELINE | 2026-11-30T02:11:38.911Z |
| <catalog>.ml.features_daily | <catalog>.gold.replenishment_alerts |  | 2026-11-29T22:06:13.660Z |
| <catalog>.gold.replenishment_alerts | <catalog>.gold.replenishment_alerts |  | 2026-11-29T22:08:14.295Z |
| <catalog>.ml.alert_candidates | <catalog>.gold.replenishment_alerts |  | 2026-11-29T22:06:13.660Z |
| <catalog>.silver.shipments | <catalog>.gold.replenishment_alerts |  | 2026-11-29T22:06:13.660Z |
| <catalog>.gold.daily_store_sku | <catalog>.gold.stockout_events | PIPELINE | 2026-11-30T02:11:38.811Z |
| <catalog>.silver.stores | <catalog>.gold.store_directory |  | 2026-11-29T23:37:59.602Z |
| <catalog>.gold.kpi_daily | <catalog>.gold.store_kpis_metrics |  | 2026-11-30T02:09:43.138Z |
| <catalog>.gold.daily_store_sku | <catalog>.ml.features_daily | JOB | 2026-11-30T02:12:38.131Z |
| <catalog>.silver.products | <catalog>.ml.features_daily | JOB | 2026-11-30T02:12:38.131Z |
| <catalog>.silver.weather | <catalog>.ml.features_daily | JOB | 2026-11-30T02:12:38.131Z |
| <catalog>.silver.promotions | <catalog>.ml.features_daily | JOB | 2026-11-30T02:12:38.131Z |
| <catalog>.silver.stores | <catalog>.ml.features_daily | JOB | 2026-11-30T02:12:38.131Z |
| <catalog>.gold.daily_store_sku | <catalog>.ml.features_daily |  | 2026-11-29T21:46:51.834Z |
| <catalog>.silver.stores | <catalog>.ml.features_daily |  | 2026-11-29T21:46:51.834Z |
| <catalog>.silver.weather | <catalog>.ml.features_daily |  | 2026-11-29T21:46:51.834Z |
| <catalog>.silver.products | <catalog>.ml.features_daily |  | 2026-11-29T21:46:51.834Z |
| <catalog>.silver.promotions | <catalog>.ml.features_daily |  | 2026-11-29T21:46:51.834Z |
| <catalog>.gold.daily_store_sku | <catalog>.ml.risk_inputs | JOB | 2026-11-30T02:21:23.106Z |
| <catalog>.silver.shipments | <catalog>.ml.risk_inputs | JOB | 2026-11-30T02:21:23.106Z |
| <catalog>.ml.forecast_daily | <catalog>.ml.risk_inputs | JOB | 2026-11-30T02:21:23.106Z |
| <catalog>.silver.shipments | <catalog>.ml.risk_inputs |  | 2026-11-29T22:03:44.782Z |
| <catalog>.ml.forecast_daily | <catalog>.ml.risk_inputs |  | 2026-11-29T22:03:44.782Z |
| <catalog>.gold.daily_store_sku | <catalog>.ml.risk_inputs |  | 2026-11-29T22:03:44.782Z |
| <catalog>.gold.replenishment_alerts | <catalog>.ops.replenishment_alerts_synced | PIPELINE | 2026-11-30T00:32:30.467Z |
| <catalog>.bronze.inventory | <catalog>.silver.inventory | PIPELINE | 2026-11-30T02:11:27.244Z |
| <catalog>.bronze.pos_sales | <catalog>.silver.pos_sales | PIPELINE | 2026-11-30T02:11:30.935Z |
| <catalog>.silver.stores | <catalog>.silver.pos_sales | PIPELINE | 2026-11-30T02:11:30.935Z |
| <catalog>.bronze.products | <catalog>.silver.products | PIPELINE | 2026-11-30T02:11:27.043Z |
| <catalog>.bronze.promotions | <catalog>.silver.promotions | PIPELINE | 2026-11-30T02:11:27.475Z |
| <catalog>.bronze.shipments | <catalog>.silver.shipments | PIPELINE | 2026-11-30T02:11:28.694Z |
| <catalog>.bronze.stores | <catalog>.silver.stores | PIPELINE | 2026-11-30T02:11:27.175Z |
| <catalog>.bronze.weather | <catalog>.silver.weather | PIPELINE | 2026-11-30T02:11:27.113Z |
