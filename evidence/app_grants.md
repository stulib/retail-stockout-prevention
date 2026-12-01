# App service principal grants (least privilege)

Grantee: the `freshmart-replenishment` app's service principal, shown as `<app-sp>`. Output of `scripts/grant_app_access.py`.

## Lakebase Postgres (database `freshmart`)

Statements:

```sql
GRANT USAGE ON SCHEMA app TO "<app-sp>";
GRANT SELECT, INSERT ON app.alert_actions TO "<app-sp>";
GRANT USAGE, SELECT ON SEQUENCE app.alert_actions_action_id_seq TO "<app-sp>";
GRANT USAGE ON SCHEMA ops TO "<app-sp>";
GRANT SELECT ON ops.replenishment_alerts_synced TO "<app-sp>";
```

`information_schema.role_table_grants` for the grantee:

| table_schema | table_name | privilege_type |
|---|---|---|
| app | alert_actions | INSERT |
| app | alert_actions | SELECT |
| ops | replenishment_alerts_synced | SELECT |

Schema USAGE (`has_schema_privilege`):

| schema | usage |
|---|---|
| app | True |
| ops | True |
| public | True |

Sequence `app.alert_actions_action_id_seq` (`has_sequence_privilege`):

| usage | select | update |
|---|---|---|
| True | True | False |

No UPDATE or DELETE on `app.alert_actions` and no sequence UPDATE: the app can append actions but cannot rewrite history. `public` USAGE is Postgres's default grant to PUBLIC; the app holds no table privileges there.

## Unity Catalog

Statements:

```sql
GRANT USE CATALOG ON CATALOG <catalog> TO `<app-sp>`;
GRANT USE SCHEMA, SELECT ON SCHEMA <catalog>.gold TO `<app-sp>`;
```

`SHOW GRANTS ... ON CATALOG <catalog>`:

| Principal | ActionType | ObjectType | ObjectKey |
|---|---|---|---|
| <app-sp> | USE CATALOG | CATALOG | <catalog> |
| account users | READ METADATA | METASTORE | metastore_aws_us_east_1 |

`SHOW GRANTS ... ON SCHEMA <catalog>.gold`:

| Principal | ActionType | ObjectType | ObjectKey |
|---|---|---|---|
| <app-sp> | SELECT | SCHEMA | <catalog>.gold |
| <app-sp> | USE SCHEMA | SCHEMA | <catalog>.gold |
| account users | READ METADATA | METASTORE | metastore_aws_us_east_1 |

## Group membership

- member of `supply_chain_admins`: **True** (HQ view for service-principal Genie calls; user-token Genie calls use the signed-in user's own row filter)

## Correction (added after the final review)

The membership note above overstates the row filter's reach. In this prototype the regional row filter is applied only to `gold.stockout_risk`. `gold.replenishment_alerts`, `gold.daily_store_sku`, `gold.kpi_daily` and the other gold/KPI tables are not row-filtered, and the Lakebase synced copy of the alerts carries no UC policy. A user-token Genie call is filtered by region only when it reads `gold.stockout_risk`.
