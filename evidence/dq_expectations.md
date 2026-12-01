# Data quality evidence

## Expectation results

```sql
SELECT flow, e.name AS expectation, sum(e.passed_records) AS passed, sum(e.failed_records) AS failed
FROM (
  SELECT origin.flow_name AS flow,
         explode(from_json(details:flow_progress.data_quality.expectations,
           'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('cb6321d7-eb68-4c35-9e64-db7a3888672d') WHERE event_type = 'flow_progress')
GROUP BY ALL ORDER BY flow, expectation
```

| flow | expectation | passed | failed |
|---|---|---|---|
| <catalog>.silver.inventory | non_negative_on_hand | 4500000 | 0 |
| <catalog>.silver.pos_sales | known_store | 4497750 | 2250 |
| <catalog>.silver.pos_sales | non_negative_units | 4497750 | 2250 |
| <catalog>.silver.pos_sales | plausible_price | 4500000 | 0 |
| <catalog>.silver.pos_sales | sku_not_null | 4497750 | 2250 |
| <catalog>.silver.products | sku_present | 500 | 0 |
| <catalog>.silver.shipments | positive_qty | 274667 | 0 |
| <catalog>.silver.stores | store_id_present | 50 | 0 |

## Bronze vs silver row counts (drops + dedupe)

```sql
SELECT 'pos_sales' AS feed, (SELECT count(*) FROM <catalog>.bronze.pos_sales) AS bronze_rows,
       (SELECT count(*) FROM <catalog>.silver.pos_sales) AS silver_rows
UNION ALL
SELECT 'inventory', (SELECT count(*) FROM <catalog>.bronze.inventory), (SELECT count(*) FROM <catalog>.silver.inventory)
```

| feed | bronze_rows | silver_rows |
|---|---|---|
| pos_sales | 4500000 | 4493250 |
| inventory | 4525000 | 4500000 |
