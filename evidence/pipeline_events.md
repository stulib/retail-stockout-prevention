# Lakeflow pipeline event log

## Pipeline updates

```sql
SELECT timestamp, details:update_progress.state AS state
FROM event_log('cb6321d7-eb68-4c35-9e64-db7a3888672d') WHERE event_type = 'update_progress' ORDER BY timestamp
```

| timestamp | state |
|---|---|
| 2026-11-29T20:53:25.339Z | WAITING_FOR_RESOURCES |
| 2026-11-29T20:53:34.428Z | INITIALIZING |
| 2026-11-29T20:54:26.543Z | SETTING_UP_TABLES |
| 2026-11-29T20:54:46.605Z | RUNNING |
| 2026-11-29T20:55:24.677Z | COMPLETED |

## Completed flows and output rows

```sql
SELECT timestamp, origin.flow_name AS flow, details:flow_progress.status AS status,
       details:flow_progress.metrics.num_output_rows AS output_rows
FROM event_log('cb6321d7-eb68-4c35-9e64-db7a3888672d')
WHERE event_type = 'flow_progress' AND details:flow_progress.status = 'COMPLETED'
ORDER BY timestamp
```

| timestamp | flow | status | output_rows |
|---|---|---|---|
| 2026-11-29T20:54:54.674Z | <catalog>.bronze.weather | COMPLETED |  |
| 2026-11-29T20:54:54.753Z | <catalog>.bronze.products | COMPLETED |  |
| 2026-11-29T20:54:55.064Z | <catalog>.bronze.shipments | COMPLETED |  |
| 2026-11-29T20:54:55.488Z | <catalog>.bronze.stores | COMPLETED |  |
| 2026-11-29T20:54:57.210Z | <catalog>.bronze.promotions | COMPLETED |  |
| 2026-11-29T20:55:00.124Z | <catalog>.bronze.pos_sales | COMPLETED |  |
| 2026-11-29T20:55:00.708Z | <catalog>.silver.weather | COMPLETED | 748 |
| 2026-11-29T20:55:02.450Z | <catalog>.bronze.inventory | COMPLETED |  |
| 2026-11-29T20:55:02.491Z | <catalog>.silver.shipments | COMPLETED | 274667 |
| 2026-11-29T20:55:02.498Z | <catalog>.silver.products | COMPLETED | 500 |
| 2026-11-29T20:55:03.288Z | <catalog>.silver.stores | COMPLETED | 50 |
| 2026-11-29T20:55:04.092Z | <catalog>.silver.promotions | COMPLETED | 2000 |
| 2026-11-29T20:55:06.476Z | <catalog>.gold.dim_products | COMPLETED | 500 |
| 2026-11-29T20:55:09.477Z | <catalog>.silver.inventory | COMPLETED | 4500000 |
| 2026-11-29T20:55:10.736Z | <catalog>.silver.pos_sales | COMPLETED | 4493250 |
| 2026-11-29T20:55:20.554Z | <catalog>.gold.daily_store_sku | COMPLETED | 4493250 |
| 2026-11-29T20:55:23.758Z | <catalog>.gold.kpi_daily | COMPLETED | 9000 |
| 2026-11-29T20:55:24.618Z | <catalog>.gold.stockout_events | COMPLETED | 362449 |
