# FreshMart Stockout Prevention on Databricks

An end-to-end Databricks prototype that predicts store-level stockouts a full supplier lead time ahead, explains each alert in plain English, and puts a ranked, actionable queue in front of store managers. The business deck is [`deck/FreshMart_Stockout_Prevention.md`](deck/FreshMart_Stockout_Prevention.md); it is rendered from the run evidence by `scripts/render_deck.py`.

## 1. Business problem and outcome

FreshMart is a fictional 50-store grocery chain with 500 SKUs. Weekly manual ordering misses promotions, heat waves and late suppliers, so 8.1% of store-SKU-days end with an empty shelf, and managers find out on the shelf walk, when it is too late to fix. This prototype forecasts demand per store-SKU, scores the chance of running out before the next delivery could arrive, and gives each manager a short, explained list of orders to approve.

Headline numbers from the committed run (`evidence/impact_summary.json`, `evidence/forecast_metrics.json`, `evidence/policy_selection.md`). The headline uses the alert policy the app actually serves: each store gets its top **20** in-stock store-SKUs a day, ranked by **expected lost-sales dollars** (normal-loss expected unmet demand over the lead time x price). That policy was **chosen on the first 14 backtest as-of days only**, from a grid fixed in advance (4 rankings, with and without the risk threshold, x 4, 8, 12 or 20 alerts per store per day), and is **reported on the last 14 held-out days**. The comparator is a **simple-rule baseline** built for this prototype (reorder when days of cover < lead time), not FreshMart's current process: FreshMart orders weekly by hand and has no alert queue. The simple rule got the same 20 slots per store per day, ranked by its own urgency (rule-flagged rows first, then fewest days of cover on last week's sales), so the two are compared at equal volume.

**Bottom line:** a governed daily replenishment queue would recover about **$3.5M a year** in lost sales (about **$2.8M net** of the assumed manager time), against $0 today, because FreshMart has no alert queue. Each store gets 20 ranked, explained alerts a day, about 40 minutes of manager time. The AI ranking is at parity with a simple days-of-cover rule (47.2% vs 46.1% of lost-sales dollars flagged in time at the same queue size, a tie within noise), so the value comes from the governed queue and the platform (Lakeflow, Unity Catalog, Lakebase, Genie, a Databricks App), not from the forecast beating a rule. A deeper queue, the simple rule's natural volume of about 27.6 alerts per store per day (about 55 minutes per store per day at 2 minutes each), would recover about $4.0M, only $180K more net; the pilot tests queue depth. Assumptions: 70% of alerts actioned, acting on an alert prevents the episode's lost sales, $2.00 handling cost per alert.

| Measure | Value |
|---|---|
| Estimated lost sales | $5.3M over 180 days, about **$10.7M a year** (validated at 92.7% of synthetic ground truth, so conservative) |
| On-shelf availability today | 91.9% |
| Recovered by an alert queue today | $0: FreshMart orders weekly by hand and has no alert queue |
| Lost-sales $ flagged a full lead time ahead, **chosen policy (20 alerts per store per day), held-out days** | 47.2% model vs 46.1% simple-rule baseline with the same queue size: a tie within noise |
| Recoverable per year, chosen policy (assumed 70% of alerts actioned; acting on an alert is assumed to prevent the episode's lost sales) | **$3.5M** model vs $3.4M simple-rule ranking: **+$83K** for the model (a tie) |
| Net of handling (assumed $2.00 per alert, about 2 minutes of manager time; 365,000 alerts a year, $730K) | **$2.8M** model vs $2.7M rule: **+$83K** |
| Deeper simple-rule queue at its natural volume (uncapped, every rule-flagged row, about 27.6 alerts per store per day = 5.5% flag rate x 500 store-SKUs) | about **$4.0M/yr** recoverable under the same assumptions, $456K more than the 20-per-store queue; net of handling $3.0M vs $2.8M ($180K more) |
| Model at the rule's own volume (held-out) | 53.7% model vs 53.3% rule: a tie |
| Sensitivity: ranking over every in-stock row on the held-out days (including rows that cannot be credited) | 43.4% model vs 45.2% rule: the rule is ahead |
| OSA projection, chosen policy (approximation) | 91.9% → about 94.6% |
| Secondary, not a workable queue: full threshold queue (every row at risk ≥ 0.10, about **49.0 alerts per store per day**) | 78.3% model vs 53.3% rule; $5.9M/yr recoverable vs $4.0M for the simple-rule baseline at its natural volume, or +$1.2M against the rule widened to the same volume (61.6% caught, $4.6M) |
| Forecast error (WAPE, 28-day hold-out) | 0.33 vs 0.51 seasonal-naive, 34% less error |
| Precision / recall at the threshold (held-out) | model 55.0% / 51.8% at a 9.8% flag rate; rule 72.3% / 38.3% at 5.5% |
| Lost sales caught at equal alert volume (5% / 10% / 15% of store-SKUs flagged) | model 49.5% / 78.6% / 87.9% vs rule 48.7% / 62.2% / 69.8% (`evidence/volume_curve.md`) |
| "Today" | 2,537 store-SKUs at risk, 2,090 of them still in stock (preventable); 1,776 store-SKUs are already empty; the app shows 1,000 alerts (each store's top 20 by expected lost-sales dollars), 101 of them West beverages (e.g. the West heat wave in the forecast lifts beverage demand) |

The honest result: the demand forecast is clearly better than seasonal-naive, but on this data that does not turn into catching more lost sales than a well-tuned days-of-cover rule. At equal queue size the two are tied, both at 20 alerts per store per day (47.2% vs 46.1%, +$83K a year for the model; ranking over every in-stock row puts the rule ahead, 45.2% vs 43.4%) and at the rule's own volume (53.7% vs 53.3%). The dollars come from working a ranked queue every day, which FreshMart does not do today, not from AI. The simple-rule baseline at its natural volume, about 27.6 alerts per store per day, would recover about $4.0M a year under the same assumptions. That is $456K more than the 20-per-store queue the app serves ($3.5M), and $180K more net of the assumed handling cost. The previous 200-alerts-a-day app (4 per store) lost to the rule, 11.6% vs 15.2%. The chosen size, 20, is the largest in the fixed grid, so a bigger queue was not tested. The recommendation is a pilot of the daily queue in pilot stores: AI vs simple-rule ranking in matched stores, each at two queue depths (20 and about 27.6 alerts per store per day), measuring action rate, minutes per alert (20 alerts × about 2 minutes ≈ 40 minutes per store per day) and lost-sales reduction, while the forecast keeps improving (weather and promotion features) until it clearly beats the simple rule.

## 2. Architecture

```
generator (local, seeded) ──► UC Volume /Volumes/<catalog>/raw/landing/<feed>/
  pos_sales, inventory, shipments, promotions, stores, products, weather (incl. 7-day forecast)
        │ Auto Loader, Lakeflow Declarative Pipeline (serverless): freshmart-ingest
        ▼
bronze.<feed> ──expectations──► silver.<feed> ──► gold.daily_store_sku, gold.stockout_events,
                                                  gold.kpi_daily, gold.dim_products
        ▼
01_train_forecast      LightGBM direct 7-day forecast, MLflow, UC model <catalog>.ml.demand_forecast@champion
        ▼
02_score_and_explain   ml.forecast_daily → ml.risk_inputs → gold.stockout_risk (+ held-out alert backtest)
                       → policy selection (tune days) → ai_query explanations
                       → gold.replenishment_alerts (top 20 per store by expected lost-sales $)
        ▼
03_governance          PII tag + column mask on gold.store_directory, regional row filter on gold.stockout_risk
        ▼
04_lakebase_and_loop   synced table → Lakebase Postgres ops.replenishment_alerts_synced (read path)
                       app.alert_actions (native Postgres, write-back) → copied to Delta gold.alert_actions
                       → gold.alert_actions_latest, gold.alert_action_kpis (closed loop)
        ├──► Genie space "FreshMart Replenishment" (gold tables + metric view gold.store_kpis_metrics)
        └──► Databricks App "freshmart-replenishment" (Streamlit): alert queue over Lakebase + Genie chat

Orchestration: Databricks Asset Bundle job freshmart-e2e = ingest → 01 → 02 → 03 → 04
```

## 3. Stage → artifact → evidence

| Stage | Code | Evidence |
|---|---|---|
| Data generation | `src/data_gen/generate.py` | `evidence/data_generation.log` |
| UC setup | `scripts/sql/setup_uc.sql` | `evidence/uc_setup.md` |
| Lakeflow | `src/pipeline/bronze.py`, `silver.py`, `gold.py`, `resources/pipeline.yml` | `evidence/pipeline_events.md`, `evidence/dq_expectations.md`, `evidence/pipeline_run.log`, `evidence/table_row_counts.md` |
| Unity Catalog governance | `notebooks/03_governance.ipynb` | outputs of that notebook, `evidence/governance_end_state.md`, `evidence/uc_lineage.md` |
| ML forecast | `notebooks/01_train_forecast.ipynb`, `src/forecast/` | `evidence/forecast_metrics.json`, `evidence/mlflow_run.md` |
| Risk scoring and GenAI | `notebooks/02_score_and_explain.ipynb`, `src/risk/risk.py` | `evidence/impact_summary.json`, `evidence/policy_selection.md`, `evidence/volume_curve.md`, `evidence/alert_samples.md` |
| Lakebase | `notebooks/04_lakebase_and_loop.ipynb`, `resources/lakebase.yml` | `evidence/lakebase_queries.md` |
| Genie | `scripts/create_genie_space.py`, `scripts/sql/metric_view.sql` | `evidence/genie_transcript.md` |
| App | `app/`, `resources/app.yml`, `scripts/grant_app_access.py`, `scripts/app_smoke.py` | `evidence/app_api_responses.md`, `evidence/app_logs.txt`, `evidence/app_grants.md` |
| Orchestration | `resources/jobs.yml`, `scripts/summarize_job_run.py` | `evidence/job_run_summary.md`, `evidence/end_to_end_run.log` |
| Notebook runs | `scripts/run_notebooks.sh` | `evidence/notebook_runs.log` |
| Deck | `scripts/render_deck.py`, `deck/template.md` | `deck/FreshMart_Stockout_Prevention.md` |

The `freshmart-e2e` job ran all five tasks to SUCCESS in about 18 minutes (`evidence/job_run_summary.md`).

## 4. How to run

Prerequisites: Python 3.12 with `uv`, the Databricks CLI logged in to a workspace with serverless compute, a serverless SQL warehouse, a Foundation Model endpoint for `ai_query`, and permission to create Lakebase instances and apps.

1. Create `.env` (git-ignored) in the repo root:

   ```bash
   DATABRICKS_CONFIG_PROFILE=<your CLI profile>
   DATABRICKS_WAREHOUSE_ID=<serverless SQL warehouse id>
   LLM_ENDPOINT=<Foundation Model endpoint, e.g. a Claude endpoint>
   CATALOG=<existing catalog you can create schemas in; defaults to freshmart>
   ```

   Load it in every shell with `set -a; source .env; set +a`.

2. Install, then register the Jupyter kernel (a fresh clone needs this before `scripts/run_notebooks.sh`):

   ```bash
   uv sync
   uv run python -m ipykernel install --sys-prefix --name python3
   uv run pytest -v
   ```

3. Create the schemas and volume, generate the data, and upload it:

   ```bash
   uv run python scripts/sqlrun.py scripts/sql/setup_uc.sql --out evidence/uc_setup.md
   uv run python -m src.data_gen.generate --out data 2>&1 | tee evidence/data_generation.log
   databricks fs cp -r data/landing dbfs:/Volumes/$CATALOG/raw/landing --overwrite
   ```

4. Deploy the pipeline, Lakebase instance and job, and run the ingest pipeline. The app is **not** deployed yet: `resources/app.yml` needs the Genie space id, which only exists after step 6, so `--select` leaves the app out:

   ```bash
   VARS=(--var catalog=$CATALOG --var warehouse_id=$DATABRICKS_WAREHOUSE_ID --var llm_endpoint=$LLM_ENDPOINT)
   databricks bundle deploy "${VARS[@]}" --select freshmart_ingest,freshmart_lb,freshmart_e2e
   databricks bundle run freshmart_ingest "${VARS[@]}"
   ```

5. Execute the notebooks locally through Databricks Connect (serverless), keeping outputs:

   ```bash
   scripts/run_notebooks.sh 01_train_forecast 02_score_and_explain 03_governance 04_lakebase_and_loop
   ```

   Notebook 03's full policy proof takes about 30 to 50 minutes and **temporarily removes the running user from the FreshMart groups** (`supply_chain_admins` and the regional manager groups) to show the mask and row filter from a no-group and a Northeast-manager view, waiting for each membership change to propagate, and ends with the user back in `supply_chain_admins` only. While it runs, the user cannot see unmasked emails or any `gold.stockout_risk` rows. To apply the tags, masks and filters without the proof, run it with `RUN_POLICY_PROOF=false scripts/run_notebooks.sh 03_governance` (the job does the same). Notebook 04 writes a few simulated manager actions as `demo.store.manager@freshmart.example`; the job turns these off (`run_demo_actions=false`), and locally `RUN_DEMO_ACTIONS=false` does the same.

6. Create the Genie space (writes `.state/genie_space_id`), then deploy the whole bundle including the app (first time the app is deployed), grant it access, and smoke-test it:

   ```bash
   uv run python scripts/create_genie_space.py
   VARS+=(--var genie_space_id=$(cat .state/genie_space_id))
   databricks bundle deploy "${VARS[@]}"
   databricks bundle run freshmart_app "${VARS[@]}"
   uv run python scripts/grant_app_access.py
   uv run python scripts/app_smoke.py
   ```

7. Run the orchestrated job end to end and summarise it:

   ```bash
   databricks bundle run freshmart_e2e "${VARS[@]}"
   uv run python scripts/summarize_job_run.py
   uv run python scripts/dump_evidence.py tables
   uv run python scripts/dump_evidence.py lineage
   ```

8. Render the deck from the evidence, and optionally build the PDF:

   ```bash
   uv run python scripts/render_deck.py
   uv run python scripts/build_deck_pdf.py   # no npm: mistune + headless Chrome
   ```

   `scripts/build_deck_pdf.py` strips the Marp front matter, splits slides on `---`, renders them with mistune and prints them with headless Chrome to `deck/FreshMart_Stockout_Prevention.pdf`. Where npm is reachable, `npx -y @marp-team/marp-cli@latest deck/FreshMart_Stockout_Prevention.md --pdf --allow-local-files -o deck/FreshMart_Stockout_Prevention.pdf` is an alternative.

Before committing outputs, run `CATALOG=$CATALOG uv run python scripts/scrub_outputs.py --check deck README.md evidence notebooks`.

## 5. Deviations from the spec, and limitations

- **No CREATE CATALOG.** The workspace forbids it, so the build uses an existing catalog set through `CATALOG` (`.env`, the bundle `--var catalog`, and the notebooks). Committed outputs show it as `<catalog>`. The bundle variable defaults to `freshmart`.
- **No UC database catalog for Lakebase.** One could not be registered on this workspace. The synced table lives in `<catalog>.ops` (Postgres `ops.replenishment_alerts_synced` in database `freshmart`), and notebook 04 copies manager actions from Lakebase `app.alert_actions` back to Delta `gold.alert_actions`. In production you would register a Lakebase database catalog or use Lakehouse Federation, so the loop reads the actions live instead of copying them.
- **Row filter scope.** The regional row filter is applied to `gold.stockout_risk` only. The alerts (`gold.replenishment_alerts`), daily (`gold.daily_store_sku`) and KPI tables (`gold.kpi_daily`, `gold.alert_action_kpis`, the metric view) are not filtered in this prototype, and the Lakebase synced copy of the alerts carries no UC policy (synced tables don't inherit UC policies). The app shows every region's alerts to any signed-in user; a production rollout would add the filter to the alert and KPI tables and region-scope the app's Lakebase queries.
- **Lineage has breaks.** Unity Catalog lineage (`evidence/uc_lineage.md`) covers ingest → silver → gold → features and the KPI views. It breaks where notebooks write pandas results with `spark.createDataFrame` (`ml.forecast_daily`, `gold.stockout_risk`, `ml.alert_candidates`, `ml.alert_backtest` have no upstream edges), and where manager actions are copied from Postgres into Delta (`gold.alert_actions` has no upstream edge to Lakebase).
- **Workspace-local groups.** Groups created through the SDK are workspace-local. The column mask and row filter therefore check `is_member` as well as `is_account_group_member`. The UC grants to `freshmart_analysts` fail with `PRINCIPAL_DOES_NOT_EXIST`, and notebook 03 shows that result as it happened. Least-privilege UC and Postgres grants are demonstrated for the app's service principal instead (`evidence/app_grants.md`: SELECT on alerts, SELECT and INSERT on actions, no UPDATE or DELETE).
- **Tag policy values.** The workspace tag policies only allow certain values, so the email column is tagged `pii_type=email` and the table `data_classification=pii` (the spec said `pii=email`).
- **Notebook order.** Governance (03) runs after scoring (02), because the row filters and masks are applied to notebook-owned tables.
- **Data and features.** A small weather feed was added (with a 7-day forecast and a West heat wave) to support the heat feature. Lags start at 7 days, because the model is a direct 7-day-horizon forecast, so the spec's `lag_1` was dropped. The synthetic data starts on 2026-02-01 (180 days, ending 2026-07-30).
- **Forecast trained to the iteration cap.** Early stopping did not fire (best iteration 1999 of 2000). WAPE had plateaued (0.3338 at 600 trees, 0.3324 at 2000), so the cap was accepted.
- **Alert policy selected on tune days, reported on held-out days.** Notebook 02 scores a fixed grid of alert policies on the first 14 backtest as-of days: rankings `revenue_at_risk` (the previous app ranking), `risk_score` (ties broken by revenue at risk, since it saturates near 1), `expected_shortfall_usd` (normal-loss expected unmet demand x price, `src/risk/risk.py`) and `model_cover_days`, each with and without the risk-threshold restriction, x 4, 8, 12 or 20 alerts per store per day. Value = annual lost sales x share caught x 70% action rate - N x 50 stores x 365 x $2.00 handling cost per alert (assumed). The highest tune value (expected shortfall, 20 per store, no threshold restriction) is the product's policy: `gold.replenishment_alerts` holds today's top 20 per store with a `priority_score` column, and the app orders by it. Only that policy and the rule at the same N are reported as the result; the eval grid in `evidence/policy_selection.md` is shown for transparency and was not used to choose. The chosen size is at the edge of the grid. **Post-hoc disclosure:** handling was charged on N x stores x 365 alerts for every candidate, including the risk-threshold variants that issue fewer (for example 17.0 per store per day at N=20). Charging the alerts actually issued would have flipped the tune pick to `model_cover_days` with the threshold at N=20 (about $2.54M vs $2.50M a year). This was found after the eval results had been seen, so the policy was not re-selected: doing so would be eval-informed (`evidence/policy_selection.md`, note at the end). **Window overlap:** the outcome windows of tune as-of days (up to one lead time) run into the first days of the eval period. This is the same time-split convention as the threshold tuning. Notebook 02 also re-applies the regional row filter on `gold.stockout_risk` right after rewriting it.
- **Calibration and threshold on separate days.** The residual scale is calibrated on the training validation window. The alert threshold is tuned on the first 14 backtest days, and every reported precision, recall and lost-sales figure comes from the last 14 held-out days.
- **Impact assumptions.** The 70% action rate is assumed, and assumed equal for every queue. Acting on an alert is assumed to prevent that episode's lost sales entirely. The headline uses the chosen policy (20 alerts per store per day), at which the model's queue recovers $83K a year more than the rule's at the same queue size (a tie), gross and net of the assumed $2.00 handling cost per alert, while the simple-rule baseline at its natural volume (about 27.6 alerts per store per day; a comparator built here, not FreshMart's current process, which has no alert queue) would recover about $4.0M, more than either; the full threshold queue (about 49 alerts per store per day) is reported as a secondary number only. The OSA projection is an approximation, because it scales a day-count stockout rate by a dollar-weighted catch rate. Lost sales are annualised from 180 days.
- **ai_query token budget.** The endpoint counts hidden reasoning tokens against `max_tokens`, so the first pass uses 400 tokens and incomplete answers are retried at 1200. In the committed run of notebook 02 (1,000 alerts), 844 explanations were retried and 0 needed the fallback text.
- **Job vs local run of notebook 03.** The job passes `run_policy_proof=false`, which skips notebook 03's group-membership proof (about 50 minutes of group propagation). Policies, tags and functions are still re-applied on every run. The committed 03 outputs come from the full local proof run.
- **Backtest weather is observed, not forecast.** The backtest feeds the model the actual observed temperature for each future day, not the weather forecast that would have been available on the as-of date, so held-out alert quality is somewhat optimistic for weather-driven demand.
- **Model version in the evidence.** The committed notebook evidence for 01 comes from the local run, which registered model version 5. The orchestrated job then retrained and registered version 6 with identical metrics (`evidence/mlflow_run.md`), and the `champion` alias now points to version 6; the final re-run of notebook 02 (which produced the committed impact numbers) scored with version 6.
- **Honest run log.** `evidence/notebook_runs.log` keeps the failed attempts as well as the successful ones.
- **No lockfile.** `uv.lock` is not committed; `pyproject.toml` holds the dependency floors.
- **Deck PDF.** `deck/FreshMart_Stockout_Prevention.pdf` (11 pages, one per slide) is built from the Markdown deck by `scripts/build_deck_pdf.py` (step 8: mistune + headless Chrome, no npm needed), because npm was unreachable from the build network. Its layout is simpler than a Marp export; `npx @marp-team/marp-cli` is an alternative where npm is reachable. The Markdown deck `deck/FreshMart_Stockout_Prevention.md` has the same content.

## 6. Data statement

All data is synthetic, generated by `src/data_gen/generate.py` (seed 42). No customer data.
