# SQL run: `scripts/sql/setup_uc.sql`

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.raw COMMENT 'Landing volume for raw file drops'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.bronze COMMENT 'Raw ingested records (Auto Loader)'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.silver COMMENT 'Cleaned, typed, deduplicated records'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.gold COMMENT 'Business-ready facts, KPIs, risk and alerts'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.ml COMMENT 'Features, forecasts, backtests, models'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.ops COMMENT 'Operational sync metadata (Lakebase pipelines)'
```

_(no result set)_

```sql
CREATE SCHEMA IF NOT EXISTS <catalog>.gov COMMENT 'Governance functions (masks, row filters)'
```

_(no result set)_

```sql
CREATE VOLUME IF NOT EXISTS <catalog>.raw.landing COMMENT 'Daily raw drops from POS, inventory, supplier, and weather systems'
```

_(no result set)_

```sql
SHOW SCHEMAS IN <catalog>
```

| databaseName |
|---|
| bronze |
| gold |
| gov |
| information_schema |
| ml |
| ops |
| raw |
| silver |
