# Table row counts

Counts run as the evidence user on the SQL warehouse; `gold.stockout_risk` is row-filtered by region (see notebook 03), and `gold.store_kpis_metrics` is counted at its (date, region, store) grain.

| table_name | row_count |
|---|---|
| <catalog>.bronze.pos_sales | 4500000 |
| <catalog>.bronze.inventory | 4525000 |
| <catalog>.bronze.shipments | 274667 |
| <catalog>.bronze.weather | 748 |
| <catalog>.bronze.promotions | 2000 |
| <catalog>.bronze.stores | 50 |
| <catalog>.bronze.products | 500 |
| <catalog>.silver.pos_sales | 4493250 |
| <catalog>.silver.inventory | 4500000 |
| <catalog>.silver.shipments | 274667 |
| <catalog>.silver.promotions | 2000 |
| <catalog>.silver.weather | 748 |
| <catalog>.silver.stores | 50 |
| <catalog>.silver.products | 500 |
| <catalog>.gold.daily_store_sku | 4493250 |
| <catalog>.gold.stockout_events | 362449 |
| <catalog>.gold.kpi_daily | 9000 |
| <catalog>.gold.dim_products | 500 |
| <catalog>.ml.features_daily | 4675000 |
| <catalog>.ml.forecast_daily | 875000 |
| <catalog>.ml.forecast_residual_scale | 5 |
| <catalog>.ml.risk_inputs | 723907 |
| <catalog>.ml.alert_backtest | 576452 |
| <catalog>.ml.alert_candidates | 1000 |
| <catalog>.gold.stockout_risk | 24964 |
| <catalog>.gold.replenishment_alerts | 1000 |
| <catalog>.gold.store_directory | 50 |
| <catalog>.gold.alert_actions | 10 |
| <catalog>.gold.alert_actions_latest | 9 |
| <catalog>.gold.alert_action_kpis | 4 |
| <catalog>.ops.replenishment_alerts_synced | 1000 |
| <catalog>.gold.store_kpis_metrics | 9000 |
