# FreshMart Stockout Prevention — Design Spec

Date: 2026-11-27
Status: Approved in conversation; pending written-spec review

## 1. Purpose

Build an end-to-end Databricks prototype for a submission that requires an
integrated journey across Lakeflow, Unity Catalog, Lakebase, ML/GenAI, Genie,
and a Databricks App, plus a business deck. The evaluator reads text only, so
execution evidence must be committed as text (notebook outputs, logs, query
results). Data is 100% synthetic. Time budget: ~4–8 hours.

## 2. Business problem

**Customer (fictional):** FreshMart, a 50-store regional grocery chain with
~500 SKUs across Fresh, Dairy, Dry Goods, Beverages, and Household.

**Problem:** ~8% out-of-stock rate on fast movers. Weekly manual ordering
ignores promotions, heat waves, and local demand spikes; supplier delays are
not surfaced; store managers discover gaps on the shelf walk, too late.

**Personas and KPIs**

| Persona | Role | KPIs |
|---|---|---|
| Executive sponsor | COO / VP Supply Chain | Lost sales from stockouts ($), on-shelf availability (OSA %), inventory carrying cost |
| Domain owner | Director of Store Ops / Replenishment | Stockout events per store-week, forecast accuracy (WAPE/MAPE), alert-to-action time |

**Impact method:** Baseline lost sales = estimated unmet demand × price on
store-SKU-days where on-hand hit 0. Unmet demand is estimated in gold as the
trailing same-weekday average of in-stock days (what a real retailer could
compute). The generator also writes a ground-truth `true_demand` file (not
ingested by the pipeline) used only to validate the estimate in evidence. "After" = baseline × backtest recall of the risk model
(share of actual stockouts flagged with ≥ lead-time warning). No invented
numbers — all deck figures come from the committed run.

## 3. Synthetic data

Seeded Python generator (`src/data_gen/generate.py`, numpy/pandas), ~180 days.

| Feed | Format | Grain | Approx. rows |
|---|---|---|---|
| `pos_sales` | CSV, one file per day | store × SKU × day (units, price, promo_flag) | ~4.5M |
| `inventory_snapshots` | JSON lines, one file per day | store × SKU × day (on_hand, on_order) | ~4.5M |
| `shipments` | CSV | PO line (promised_date, actual_date, qty) | ~200K |
| `promotions` | CSV | promo calendar (sku, region, start, end, discount) | ~2K |
| `stores` | CSV | store_id, name, region, store_manager_email | 50 |
| `products` | CSV | sku, name, category, case_pack, unit_cost, lead_time_days | 500 |

Demand signal: base rate per SKU × store size × day-of-week lift × promo lift
× heat-wave lift (Beverages, ~6 hot days) + noise. Inventory simulated with a
naive weekly reorder policy plus injected supplier delays, which naturally
produces stockouts. Sales = min(demand, on_hand). True demand is written to
`_ground_truth/true_demand.csv` for validation only.

Injected dirty data (for DQ expectations): negative quantities, null SKUs,
unknown store IDs, a duplicated snapshot file.

Scale knob: `--stores`, `--skus`, `--days` flags so it can be reduced if
needed (e.g., 50×200×180 ≈ 1.8M rows) without code changes.

## 4. Architecture

```
generator (local, seeded) ──► UC Volume /Volumes/freshmart/raw/landing/<feed>/
        │ Auto Loader — Lakeflow Declarative Pipeline (serverless)
        ▼
bronze_<feed>  ──expectations──►  silver_<feed>  ──►  gold_daily_store_sku
                                                      gold_stockout_events
        ▼
02 train forecast (MLflow, UC model freshmart.ml.demand_forecast@champion)
        ▼
03 score → gold_stockout_risk → ai_query → gold_replenishment_alerts
        ├──► Lakebase synced table  alerts_synced  (read path for app)
        ├──► Genie space (gold tables + metric view)
        └──► Databricks App (Streamlit)
                 └──► Lakebase native table alert_actions (write-back)
                          └──► registered as UC catalog → gold KPIs (closed loop)
```

### 4.1 Lakeflow (ingest)
- Lakeflow Declarative Pipeline, serverless, Python API (`pyspark.pipelines`
  / `dlt` depending on workspace support), defined in the bundle.
- Bronze: Auto Loader (`cloudFiles`) per feed with `_ingest_file` and
  `_ingest_ts` metadata columns.
- Silver: typed, deduplicated, with expectations:
  `expect_or_drop` for null SKU, negative qty, unknown store; `expect` (warn)
  for price outliers.
- Gold: `gold_daily_store_sku` (sales, demand proxy, on_hand, on_order,
  promo, stockout flag), `gold_stockout_events`, `gold_kpi_daily`.

### 4.2 Unity Catalog (govern)
- Catalog `freshmart`; schemas `raw` (volume), `bronze`, `silver`, `gold`, `ml`, `ops`.
- Table and column comments on all gold tables.
- Tag `pii=email` on `stores.store_manager_email`; column mask showing the full
  value only to group `supply_chain_admins`.
- Row filter on gold alert/risk tables: group `regional_managers_<region>`
  sees only its region; admins see all.
- App service principal: least-privilege `SELECT` on gold, use on catalog/schema.
- Evidence: `DESCRIBE TABLE EXTENDED`, `SHOW GRANTS`, masked vs unmasked query
  outputs, `system.access.table_lineage` query results.
- If account-level group creation is not permitted on the workspace, groups are
  created as workspace-local groups; if neither is possible, the mask/filter
  functions use `is_account_group_member` against a group that exists and the
  limitation is documented.

### 4.3 ML (forecast + risk)
- LightGBM global regressor, horizon 1–7 days, target = daily units sold.
- Features: lag_1, lag_7, lag_14, rolling mean 7/28, day of week, promo flag,
  heat flag, store size, category (categorical).
- Time split: last 28 days = backtest. Baseline = seasonal naive (same weekday
  last week). Metrics: WAPE, MAPE, bias; reported model vs baseline.
- MLflow: params, metrics, feature importance artifact, signature, input
  example; registered to UC as `freshmart.ml.demand_forecast`, alias `champion`.
- Training executes locally via Databricks Connect (serverless) pulling an
  aggregated pandas frame; fallback is running the same notebook on workspace
  serverless if local memory is insufficient.
- Risk math (pure Python module `src/risk/risk.py`, unit-tested):
  - `available = on_hand + on_order_arriving_within_lead_time`
  - `days_of_cover = available / max(forecast_daily, ε)`
  - `risk_score = P(sum demand over lead_time > available)` assuming normal
    error with σ from backtest residuals per category.
  - `suggested_order_qty = ceil_to_case_pack(max(0, forecast_over(lead_time +
    review_period) + safety_stock − available))`, safety_stock = z·σ·√LT.
- Backtest of alerts: score as of each day in the backtest window; recall =
  share of actual stockout events flagged with risk ≥ threshold at least
  lead_time days ahead; precision likewise. Threshold chosen for ~precision
  ≥ 0.5.

### 4.4 GenAI (explain)
- `ai_query()` with a workspace Foundation Model endpoint (prefer a Claude or
  Llama instruct endpoint available on the workspace) over the top N (~200)
  alerts by risk × revenue at risk.
- Prompt inputs: store, SKU, category, days of cover, forecast, promo status,
  recent trend, open shipment delays. Output: ≤2 sentences reason + 1 action.
- Stored as `llm_explanation` in `gold_replenishment_alerts`. Sample outputs
  committed verbatim.

### 4.5 Lakebase (serve)
- One Lakebase Postgres instance (smallest capacity), created via bundle or CLI.
- Synced table: `gold_replenishment_alerts` → Lakebase (snapshot sync mode),
  primary key `alert_id`.
- Native Postgres table `alert_actions(alert_id, action, adjusted_qty,
  actor, acted_at, note)` in a separate schema.
- Lakebase database registered as a UC catalog so `alert_actions` is
  queryable from the lakehouse; `gold_kpi_alert_actions` view joins actions to
  alerts for alert-to-action time and actioned %.

### 4.6 Genie
- Space created via API over `gold_daily_store_sku`, `gold_replenishment_alerts`,
  `gold_kpi_daily`, `stores`, `products`, and the actions view; with text
  instructions (definitions of OSA, lost sales, at-risk) and sample questions.
- Metric view (if supported on workspace) for OSA %, lost sales $, at-risk SKU count.
- Evidence: 5–6 benchmark questions via Genie Conversation API with generated SQL
  and result rows → `evidence/genie_transcript.md`.

### 4.7 Databricks App (surface)
- Streamlit app, Python, deployed via bundle.
- Tab "Alert Queue": filters region/store/category; table of alerts from
  Lakebase with LLM explanation; Approve / Adjust qty / Dismiss writes to
  `alert_actions`.
- Tab "Ask FreshMart": Genie Conversation API chat.
- KPI header: at-risk SKUs today, projected lost sales avoidable ($), alerts actioned %.
- Auth: app service principal with Lakebase OAuth token (database resource
  binding) and Genie space resource.
- Graceful degradation: clear error banners if Lakebase or Genie unavailable.
- Evidence: app deployment status, app logs, and scripted HTTP/API calls
  against the same backend functions → `evidence/app_api_responses.md`.

### 4.8 Orchestration
- Bundle job `freshmart_e2e`: generate/upload → pipeline update → train →
  score/explain → sync refresh → evidence dump. Job run output and pipeline
  event log exported as text.

## 5. Execution evidence (text-only)

| Artifact | Source |
|---|---|
| `notebooks/*.ipynb` with outputs | executed locally via Databricks Connect + `jupyter nbconvert --execute` |
| `evidence/pipeline_events.md` | pipeline event log query (flow progress, row counts) |
| `evidence/dq_expectations.md` | expectation pass/drop counts |
| `evidence/mlflow_run.md` | run id, params, metrics, model version |
| `evidence/genie_transcript.md` | Genie API questions, SQL, results |
| `evidence/lakebase_queries.md` | psql query results, write-back round trip |
| `evidence/app_api_responses.md` | app status + backend call outputs |
| `evidence/end_to_end_run.log` | bundle deploy/run logs |

## 6. Repository layout

```
databricks.yml
resources/            pipeline.yml, jobs.yml, app.yml, lakebase.yml
src/data_gen/         generate.py
src/pipeline/         bronze.py, silver.py, gold.py
src/risk/             risk.py
notebooks/            01_governance, 02_train_forecast, 03_score_and_explain,
                      04_lakebase_and_loop (.ipynb, committed with outputs)
scripts/              create_genie_space.py, dump_evidence.py, run_notebooks.sh
app/                  app.py, app.yaml, requirements.txt
evidence/             (see §5)
tests/                test_generator.py, test_risk.py
deck/                 FreshMart_Stockout_Prevention.md (+ .pdf)
docs/superpowers/specs/
README.md             story, architecture, how to run, where the evidence is
```

## 7. Error handling and robustness
- All SQL/DDL idempotent (`CREATE OR REPLACE`, `IF NOT EXISTS`).
- Pipeline expectations quarantine bad rows rather than failing.
- App shows banners instead of crashing on backend errors.
- Feature fallbacks documented in README if a workspace capability (metric
  views, account groups, a specific FM endpoint) is unavailable.

## 8. Testing
- Unit (pytest, TDD): generator invariants (sales ≤ demand, sales ≤ on_hand,
  determinism with seed, dirty-row injection counts); risk math
  (days_of_cover, risk_score monotonicity, case-pack rounding, zero-forecast edge).
- Integration: the full bundle run producing every evidence artifact.

## 9. Deck (~10 slides, Markdown → PDF)
1. Outcome headline (recoverable lost sales $/yr, OSA point gain)
2. The problem at FreshMart (today's process, cost)
3. What each buyer cares about (COO vs Dir. Store Ops KPIs)
4. Solution: the data journey (6 stages, one platform)
5. Demo flow (store manager morning)
6. Model results vs baseline (WAPE, recall/precision)
7. Governance and trust (masks, row filters, lineage)
8. Impact math (assumptions explicit, annualized)
9. Rollout plan (pilot 5 stores → region → chain)
10. Asks / next steps
All figures sourced from evidence files.

## 10. Hygiene and constraints
- No secrets, tokens, workspace hostnames, or profile names in the repo
  (bundle targets use variables; README documents setup).
- Synthetic data only; no customer data or names. Generated data files are
  git-ignored (only small samples committed).
- Repo is public on the user's personal GitHub, created via `gh`; first push
  requires explicit user confirmation.

## 11. Out of scope
- Real-time streaming from POS, multi-echelon (DC) optimization, supplier
  portal, production CI/CD, auth beyond workspace groups.
