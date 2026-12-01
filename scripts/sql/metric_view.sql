CREATE OR REPLACE VIEW {catalog}.gold.store_kpis_metrics
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: {catalog}.gold.kpi_daily
dimensions:
  - name: Sale Date
    expr: sale_date
  - name: Region
    expr: region
  - name: Store
    expr: store_name
measures:
  - name: On-Shelf Availability
    expr: 1 - SUM(stockout_days) / SUM(store_sku_days)
  - name: Estimated Lost Sales
    expr: SUM(est_lost_sales)
  - name: Revenue
    expr: SUM(revenue)
  - name: Stockout Days
    expr: SUM(stockout_days)
$$;
