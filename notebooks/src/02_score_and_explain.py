# %% [markdown]
# # 02 · Score stockout risk, backtest alerts, explain with GenAI

# %%
import os, sys
sys.path.insert(0, os.path.abspath(".."))
from src.nb_bootstrap import bootstrap
bootstrap(globals())   # defines spark (local Connect if needed), param(), CATALOG, REPO_ROOT, LOCAL_EVIDENCE

# %%
import datetime as dt, json
import numpy as np, pandas as pd, mlflow
from src.forecast.features import RAW_COLUMNS, to_model_matrix
from src.risk.risk import (choose_threshold, days_of_cover, expected_shortfall_units, precision_recall,
                           stockout_probability, suggested_order_qty)
C = CATALOG
LLM_ENDPOINT = param("llm_endpoint", "databricks-claude-sonnet-5-5")
BACKTEST_DAYS, ACTION_RATE = 28, 0.70
# Alert policy grid (fixed before any result was seen): rankings x per-store daily queue sizes, and the cost of handling
# one alert (assumption: about 2 minutes of store-manager time, $2.00).
POLICY_RANKINGS = ("revenue_at_risk", "risk_score", "expected_shortfall_usd", "model_cover_days")
POLICY_SIZES = (4, 8, 12, 20)
HANDLING_COST_USD = 2.00
TUNE_DAYS = 14; EVAL_DAYS = BACKTEST_DAYS - TUNE_DAYS
mlflow.set_registry_uri("databricks-uc")
model = mlflow.lightgbm.load_model(f"models:/{C}.ml.demand_forecast@champion")
max_date = spark.sql(f"SELECT max(sale_date) FROM {C}.gold.daily_store_sku").first()[0]
start = max_date - dt.timedelta(days=BACKTEST_DAYS)
print("today (as-of) =", max_date, "| backtest from", start, "| LLM endpoint:", LLM_ENDPOINT)

# %% [markdown]
# ## Forecast every store-SKU-day from the backtest start through today + 7

# %%
cols = ", ".join(["store_id", "sku", "sale_date"] + RAW_COLUMNS)
feat = spark.sql(f"SELECT {cols} FROM {C}.ml.features_daily WHERE sale_date > DATE'{start}'").toPandas()
feat["forecast_units"] = np.clip(model.predict(to_model_matrix(feat)), 0, None)
(spark.createDataFrame(feat[["store_id", "sku", "sale_date", "forecast_units"]])
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{C}.ml.forecast_daily"))
print(f"{len(feat):,} forecast rows")

# %% [markdown]
# ## Risk inputs per as-of date: on hand, inbound within lead time, forecast, recent sales, outcome label

# %%
spark.sql(f"""
CREATE OR REPLACE TABLE {C}.ml.risk_inputs AS
WITH asof AS (SELECT explode(sequence(DATE'{start}', DATE'{max_date}')) AS as_of_date),
pos AS (
  SELECT a.as_of_date, g.store_id, g.store_name, g.region, g.sku, g.product_name, g.category,
         g.lead_time_days, g.case_pack, g.unit_price, g.on_hand_eod
  FROM asof a JOIN {C}.gold.daily_store_sku g ON g.sale_date = a.as_of_date),
fc AS (
  SELECT a.as_of_date, f.store_id, f.sku, avg(f.forecast_units) AS forecast_daily
  FROM asof a JOIN {C}.ml.forecast_daily f
    ON f.sale_date > a.as_of_date AND f.sale_date <= date_add(a.as_of_date, 7)
  GROUP BY ALL),
inb AS (
  SELECT p.as_of_date, p.store_id, p.sku, sum(s.qty) AS inbound_within_lt
  FROM pos p JOIN {C}.silver.shipments s
    ON s.store_id = p.store_id AND s.sku = p.sku AND s.order_date <= p.as_of_date
   AND s.promised_date > p.as_of_date AND s.promised_date <= date_add(p.as_of_date, p.lead_time_days)
   AND (s.actual_date IS NULL OR s.actual_date > p.as_of_date)
  GROUP BY ALL),
recent AS (
  SELECT p.as_of_date, p.store_id, p.sku, avg(g.units_sold) AS avg_sales_last_7
  FROM pos p JOIN {C}.gold.daily_store_sku g
    ON g.store_id = p.store_id AND g.sku = p.sku
   AND g.sale_date > date_sub(p.as_of_date, 7) AND g.sale_date <= p.as_of_date
  GROUP BY ALL),
lbl AS (
  SELECT p.as_of_date, p.store_id, p.sku, max(CAST(g.stockout_flag AS INT)) AS actual_stockout_within_lt,
         count(g.sale_date) AS days_observed
  FROM pos p JOIN {C}.gold.daily_store_sku g
    ON g.store_id = p.store_id AND g.sku = p.sku
   AND g.sale_date > p.as_of_date AND g.sale_date <= date_add(p.as_of_date, p.lead_time_days)
  GROUP BY ALL)
SELECT p.*, coalesce(fc.forecast_daily, 0) AS forecast_daily,
       coalesce(inb.inbound_within_lt, 0) AS inbound_within_lt,
       coalesce(recent.avg_sales_last_7, 0) AS avg_sales_last_7,
       lbl.actual_stockout_within_lt, coalesce(lbl.days_observed, 0) AS days_observed
FROM pos p
LEFT JOIN fc USING (as_of_date, store_id, sku)
LEFT JOIN inb USING (as_of_date, store_id, sku)
LEFT JOIN recent USING (as_of_date, store_id, sku)
LEFT JOIN lbl USING (as_of_date, store_id, sku)
""")
ri = spark.table(f"{C}.ml.risk_inputs").toPandas()
ri["as_of_date"] = pd.to_datetime(ri.as_of_date).dt.date
scale = spark.table(f"{C}.ml.forecast_residual_scale").toPandas()
ri = ri.merge(scale, on="category", how="left")
ri["k"] = ri["k"].fillna(scale.k.median() if len(scale) else 1.0)
lt = ri.lead_time_days.astype(float)
ri["available"] = ri.on_hand_eod + ri.inbound_within_lt
ri["sigma_daily"] = ri.k * np.sqrt(np.maximum(ri.forecast_daily, 0.25))
ri["days_of_cover"] = days_of_cover(ri.available, ri.forecast_daily)
ri["risk_score"] = stockout_probability(ri.available, ri.forecast_daily * lt, ri.sigma_daily * np.sqrt(lt))
ri["suggested_order_qty"] = suggested_order_qty(ri.available, ri.forecast_daily, ri.sigma_daily, ri.lead_time_days, ri.case_pack)
ri["revenue_at_risk"] = np.maximum(ri.forecast_daily * lt - ri.available, 0) * ri.unit_price
ri["expected_shortfall_usd"] = (expected_shortfall_units(ri.available, ri.forecast_daily * lt, ri.sigma_daily * np.sqrt(lt))
                                * ri.unit_price)   # normal-loss expected unmet demand over the lead time, in $
ri["rule_flag"] = ri.available < ri.avg_sales_last_7 * lt   # today's manual heuristic: cover < lead time
ri["rule_cover"] = ri.available / np.maximum(ri.avg_sales_last_7, 0.01)   # the rule's urgency: days of cover on recent sales
assert np.isfinite(ri[["days_of_cover", "risk_score", "revenue_at_risk", "expected_shortfall_usd", "rule_cover"]].to_numpy()).all()
print(f"{len(ri):,} risk rows")

# %% [markdown]
# ## Backtest: would the alerts have warned a full lead time ahead?
# To avoid grading the model on the data used to pick its threshold, the 28 backtest as-of dates are split in time:
# the alert threshold is chosen on the FIRST 14 days (tune), and every reported metric (precision, recall, flag rates,
# lost-sales-caught for the model, the manual rule and a volume-matched model) comes only from the LAST 14 days
# (held-out eval). The rule has no tuned parameters, so it is evaluated on the same held-out days.

# %%
eval_start = start + dt.timedelta(days=TUNE_DAYS)
bt = ri[(ri.as_of_date < max_date) & (ri.days_observed == ri.lead_time_days) & (ri.on_hand_eod > 0)].copy()
bt["y"] = bt.actual_stockout_within_lt.fillna(0)
bt_tune, bt_eval = bt[bt.as_of_date < eval_start], bt[bt.as_of_date >= eval_start]
thr, tune_prec, tune_rec = choose_threshold(bt_tune.risk_score, bt_tune.y)
prec, rec = precision_recall(bt_eval.risk_score >= thr, bt_eval.y)
rule_prec, rule_rec = precision_recall(bt_eval.rule_flag, bt_eval.y)
model_flag_rate = float((bt_eval.risk_score >= thr).mean()); rule_flag_rate = float(bt_eval.rule_flag.mean())
print(f"tune rows {len(bt_tune):,} (as-of < {eval_start}) | eval rows {len(bt_eval):,} (as-of >= {eval_start})")
print(f"threshold chosen on tune: {thr} (tune precision={tune_prec:.1%} recall={tune_rec:.1%})")
print(f"HELD-OUT model alerts: precision={prec:.1%} recall={rec:.1%} flag rate={model_flag_rate:.2%} | "
      f"manual rule: precision={rule_prec:.1%} recall={rule_rec:.1%} flag rate={rule_flag_rate:.2%}")
(spark.createDataFrame(bt.drop(columns=["k"])).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{C}.ml.alert_backtest"))

# %%
episodes = spark.sql(f"""
WITH s AS (
  SELECT store_id, sku, sale_date, stockout_flag, est_lost_sales, lead_time_days,
         CASE WHEN stockout_flag AND NOT coalesce(lag(stockout_flag) OVER (PARTITION BY store_id, sku ORDER BY sale_date), false)
              THEN 1 ELSE 0 END AS episode_start
  FROM {C}.gold.daily_store_sku),
g AS (SELECT *, sum(episode_start) OVER (PARTITION BY store_id, sku ORDER BY sale_date) AS episode_id FROM s)
SELECT store_id, sku, episode_id, min(sale_date) AS start_date, max(lead_time_days) AS lead_time_days,
       date_sub(min(sale_date), max(lead_time_days)) AS as_of_date,
       sum(est_lost_sales) AS lost_sales, count(*) AS days_out
FROM g WHERE stockout_flag GROUP BY store_id, sku, episode_id
""").toPandas()
for col in ("as_of_date", "start_date"):
    episodes[col] = pd.to_datetime(episodes[col]).dt.date
ep = episodes[(episodes.as_of_date >= eval_start) & (episodes.start_date <= max_date)].copy()
ep = ep.merge(ri[["as_of_date", "store_id", "sku", "risk_score", "rule_flag", "on_hand_eod"]],
              on=["as_of_date", "store_id", "sku"], how="inner")
ep = ep[ep.on_hand_eod > 0]
tot = max(ep.lost_sales.sum(), 1e-9)

def caught_top_k(rows, k):
    """Lost-sales share caught if exactly the first k rows of `rows` (already ranked) are flagged."""
    keys = set(zip(rows.as_of_date.head(k), rows.store_id.head(k), rows.sku.head(k)))
    flagged = [x in keys for x in zip(ep.as_of_date, ep.store_id, ep.sku)]
    return float(ep.lost_sales[flagged].sum() / tot)

by_model = bt_eval.sort_values("risk_score", ascending=False, kind="stable")                  # model's own ranking
by_rule = bt_eval.sort_values(["rule_cover", "available"], ascending=[True, True], kind="stable")  # rule's urgency
K = int(bt_eval.rule_flag.sum()); K_model = int((bt_eval.risk_score >= thr).sum())
lost_caught_pct = float(ep.lost_sales[ep.risk_score >= thr].sum() / tot)
rule_lost_caught_pct = float(ep.lost_sales[ep.rule_flag].sum() / tot)
vm_lost_caught_pct = caught_top_k(by_model, K)                 # model flagged at the rule's volume
rule_at_model_volume_pct = caught_top_k(by_rule, K_model)      # rule (ranked by cover days) flagged at the model's volume
print(f"HELD-OUT stockout episodes: {len(ep):,} | lost sales flagged a full lead time ahead: "
      f"model {lost_caught_pct:.1%} vs manual rule {rule_lost_caught_pct:.1%}")
print(f"matched volume: model at the rule's volume (top {K:,} rows) {vm_lost_caught_pct:.1%} vs rule {rule_lost_caught_pct:.1%} | "
      f"rule at the model's volume (top {K_model:,} rows) {rule_at_model_volume_pct:.1%} vs model {lost_caught_pct:.1%}")

# %% [markdown]
# ## Both methods at matched alert volumes
# The model flags more rows than the manual rule, so comparing them at their own thresholds mixes ranking quality with
# alert volume. Here each method is ranked by its own urgency (model: risk score; rule: days of cover, lowest first) and
# flags the top 5%, 10% and 15% of held-out as-of rows, so lost-sales-caught is compared at identical volumes.

# %%
curve = {}
for pct in (5, 10, 15):
    kk = int(round(len(bt_eval) * pct / 100))
    curve[pct] = (caught_top_k(by_model, kk), caught_top_k(by_rule, kk))
curve_md = ("| flag_rate | model_lost_sales_caught | rule_lost_sales_caught |\n|---|---|---|\n" +
            "\n".join(f"| {p}% | {m:.1%} | {r:.1%} |" for p, (m, r) in curve.items()))
print(curve_md)

# %% [markdown]
# ## Choose the alert policy honestly: select on TUNE days, report on held-out EVAL days
# The app shows each store a short daily queue. A policy is a ranking plus a per-store queue size N: every as-of day,
# each store gets its top N in-stock store-SKUs by the ranking. The grid is fixed in advance:
# - rankings: `revenue_at_risk` (forecast shortfall over the lead time x price, the previous app ranking), `risk_score`
#   (stockout probability; it saturates near 1, so ties are broken by revenue at risk), `expected_shortfall_usd`
#   (normal-loss expected unmet demand over the lead time x price) and `model_cover_days` (model days of cover,
#   lowest first, ties by revenue at risk); each with and without restricting to rows at or above the risk threshold
# - N in {4, 8, 12, 20} alerts per store per day
# - value per year = annual lost sales x lost-sales share caught x action rate (70%) - alerts per year x $2.00 handling
#   cost (assumed ~2 minutes of manager time per alert), with alerts per year = N x stores x 365
#
# The policy with the highest value on the first 14 as-of days (tune) is chosen. Its result, and the manual rule given
# the same per-store queue (rule-flagged rows first, then fewest days of cover on last week's sales; ties: fewest units
# available), is then reported on the last 14 days (held-out eval). The eval grid is printed for transparency only and
# is not used for selection. Lost-sales caught uses the same episode method as above (episodes attributed to the as-of
# date one lead time before they start, in-stock on that date) and assumes acting on an alert prevents the episode.

# %%
k = spark.sql(f"""
SELECT count(DISTINCT store_id) AS stores, count(DISTINCT sale_date) AS days,
       sum(stockout_days) / sum(store_sku_days) AS stockout_rate, sum(est_lost_sales) AS lost_sales
FROM {C}.gold.kpi_daily""").first()
annual_lost = float(k.lost_sales) * 365 / k.days
n_stores = int(ri.store_id.nunique())

RANK_KEYS = {   # (sort columns, ascending); sku last makes every ranking deterministic
    "revenue_at_risk": (["revenue_at_risk", "risk_score", "sku"], [False, False, True]),
    "risk_score": (["risk_score", "revenue_at_risk", "sku"], [False, False, True]),
    "expected_shortfall_usd": (["expected_shortfall_usd", "sku"], [False, True]),
    "model_cover_days": (["days_of_cover", "revenue_at_risk", "sku"], [True, False, True]),
    "rule": (["rule_flag", "rule_cover", "available", "sku"], [False, True, True, True]),   # comparator, not tuned
}

def policy_queue(rows, ranking, n, use_threshold=False):
    """Top n rows per store per as-of date by `ranking` (rows are already the in-stock candidates)."""
    if use_threshold:
        rows = rows[rows.risk_score >= thr]
    cols, asc = RANK_KEYS[ranking]
    return rows.sort_values(cols, ascending=asc, kind="stable").groupby(["as_of_date", "store_id"], sort=False).head(n)

def priority_score(rows, ranking):
    """The ranking value oriented so that DESC = most urgent (what the app orders by)."""
    return -rows.days_of_cover if ranking == "model_cover_days" else rows[RANK_KEYS[ranking][0][0]].astype(float)

def caught_in(rows, epx):
    """Lost-sales share of episodes `epx` whose (as-of, store, sku) is in `rows`."""
    keys = set(zip(rows.as_of_date, rows.store_id, rows.sku))
    flagged = np.array([x in keys for x in zip(epx.as_of_date, epx.store_id, epx.sku)], dtype=bool)
    return float(epx.lost_sales[flagged].sum() / max(epx.lost_sales.sum(), 1e-9))

def policy_value(caught, n):
    return annual_lost * caught * ACTION_RATE - n * n_stores * 365 * HANDLING_COST_USD

# Tune-window episodes, built exactly like `ep` (eval) above but attributed to as-of dates in the tune window.
ep_tune = episodes[(episodes.as_of_date >= start) & (episodes.as_of_date < eval_start)].copy()
ep_tune = ep_tune.merge(ri[["as_of_date", "store_id", "sku", "on_hand_eod"]], on=["as_of_date", "store_id", "sku"], how="inner")
ep_tune = ep_tune[ep_tune.on_hand_eod > 0]
print(f"tune episodes {len(ep_tune):,} (as-of {start} .. {eval_start - dt.timedelta(days=1)}) | "
      f"eval episodes {len(ep):,} (as-of >= {eval_start})")

def grid(rows, epx):
    out = []
    for n in POLICY_SIZES:
        for r in POLICY_RANKINGS:
            for use_thr in (False, True):
                q = policy_queue(rows, r, n, use_thr)
                c = caught_in(q, epx)
                out.append({"ranking": r, "risk_threshold": use_thr, "n_per_store": n, "caught": c,
                            "alerts_per_store_per_day": len(q) / rows.as_of_date.nunique() / n_stores,
                            "value_usd": policy_value(c, n)})
        q = policy_queue(rows, "rule", n)
        c = caught_in(q, epx)
        out.append({"ranking": "rule (comparator)", "risk_threshold": False, "n_per_store": n, "caught": c,
                    "alerts_per_store_per_day": len(q) / rows.as_of_date.nunique() / n_stores,
                    "value_usd": policy_value(c, n)})
    return pd.DataFrame(out)

def grid_md(g):
    return ("| ranking | risk >= threshold only | N / store / day | lost sales caught | alerts / store / day | value / yr |\n"
            "|---|---|---|---|---|---|\n" +
            "\n".join(f"| {x.ranking} | {'yes' if x.risk_threshold else 'no'} | {x.n_per_store} | {x.caught:.1%} | "
                      f"{x.alerts_per_store_per_day:.1f} | ${x.value_usd:,.0f} |" for x in g.itertuples()))

tune_grid = grid(bt_tune, ep_tune)
cands = tune_grid[tune_grid.ranking != "rule (comparator)"]
best = cands.loc[cands.value_usd.idxmax()]
POLICY_RANKING, POLICY_N, POLICY_THRESHOLD = str(best.ranking), int(best.n_per_store), bool(best.risk_threshold)
thr_effect = cands.pivot_table(index=["ranking", "n_per_store"], columns="risk_threshold", values="caught")
thr_max_change = float((thr_effect[True] - thr_effect[False]).abs().max())
print("TUNE grid (selection uses only these rows):\n" + grid_md(tune_grid))
print(f"\nCHOSEN on tune days: ranking={POLICY_RANKING}, N={POLICY_N} per store per day, "
      f"risk-threshold restriction={'yes' if POLICY_THRESHOLD else 'no'} (tune value ${best.value_usd:,.0f}/yr, "
      f"caught {best.caught:.1%}) | largest change in tune caught share from the threshold restriction: {thr_max_change:.1%}")

# %%
# Held-out EVAL days: the chosen policy, and the rule given the same per-store queue size.
pol_model = policy_queue(bt_eval, POLICY_RANKING, POLICY_N, POLICY_THRESHOLD)
pol_rule = policy_queue(bt_eval, "rule", POLICY_N)
n_eval_dates = int(bt_eval.as_of_date.nunique())
policy_model_caught = caught_in(pol_model, ep); policy_rule_caught = caught_in(pol_rule, ep)
policy_model_apsd = len(pol_model) / n_eval_dates / n_stores; policy_rule_apsd = len(pol_rule) / n_eval_dates / n_stores
policy_alerts_per_year = POLICY_N * n_stores * 365
policy_handling_annual = policy_alerts_per_year * HANDLING_COST_USD
policy_recoverable = annual_lost * policy_model_caught * ACTION_RATE
rule_policy_recoverable = annual_lost * policy_rule_caught * ACTION_RATE
print(f"HELD-OUT eval ({n_eval_dates} as-of days), policy {POLICY_RANKING} top {POLICY_N}/store/day: "
      f"model {policy_model_caught:.1%} vs rule {policy_rule_caught:.1%} of lost sales flagged a lead time ahead")
print(f"recoverable/yr (gross, {ACTION_RATE:.0%} actioned): model ${policy_recoverable:,.0f} vs rule ${rule_policy_recoverable:,.0f} "
      f"| handling ${policy_handling_annual:,.0f}/yr each | net: model ${policy_recoverable - policy_handling_annual:,.0f} "
      f"vs rule ${rule_policy_recoverable - policy_handling_annual:,.0f} | incremental ${policy_recoverable - rule_policy_recoverable:,.0f}")
eval_grid = grid(bt_eval, ep)
print("\nEVAL grid — for transparency only, NOT used for selection:\n" + grid_md(eval_grid))
# Sensitivity: rank over ALL in-stock rows on the held-out dates, as the live app would, including rows whose outcome
# window runs past the last observed day (they take queue slots but cannot be credited).
pool = ri[(ri.as_of_date >= eval_start) & (ri.as_of_date < max_date) & (ri.on_hand_eod > 0)].copy()
pool_policy_pct = caught_in(policy_queue(pool, POLICY_RANKING, POLICY_N, POLICY_THRESHOLD), ep)
pool_rule_policy_pct = caught_in(policy_queue(pool, "rule", POLICY_N), ep)
n_pool_days = int(pool.as_of_date.nunique())
model_flags_per_day_full = int((pool.risk_score >= thr).sum()) / n_pool_days
print(f"sensitivity, ranking over all in-stock rows: model {pool_policy_pct:.1%} vs rule {pool_rule_policy_pct:.1%}")
print(f"alerts per store per day: policy {POLICY_N} | full threshold queue {model_flags_per_day_full / n_stores:.1f}")
policy_md = (
    "# Alert policy selection (tune days select, held-out eval days report)\n\n"
    f"- Tune: {len(bt_tune.as_of_date.unique())} as-of days {start} .. {eval_start - dt.timedelta(days=1)} "
    f"({len(ep_tune):,} episodes). Eval: {n_eval_dates} as-of days from {eval_start} ({len(ep):,} episodes).\n"
    f"- Per-store queues: each store gets its top N in-stock store-SKUs per as-of day. Rule comparator: rule-flagged rows "
    "first, then fewest days of cover on last week's sales, then fewest units available (not tuned).\n"
    f"- Value / yr = annual lost sales (${annual_lost:,.0f}) x caught x action rate ({ACTION_RATE:.0%}, assumed) "
    f"- N x {n_stores} stores x 365 x ${HANDLING_COST_USD:.2f} handling cost per alert (assumed: ~2 minutes of manager "
    "time). Acting on an alert is assumed to prevent the episode's lost sales.\n"
    f"- Risk threshold restriction (risk_score >= {thr}): largest change in tune caught share across the grid {thr_max_change:.1%}.\n\n"
    "## Tune grid (used for selection)\n\n" + grid_md(tune_grid) + "\n\n"
    f"## Chosen policy\n\n**{POLICY_RANKING}, top {POLICY_N} per store per day, risk-threshold restriction "
    f"{'on' if POLICY_THRESHOLD else 'off'}**: the highest tune value (${best.value_usd:,.0f}/yr, {best.caught:.1%} caught on "
    "tune days) among the fixed candidates. The rule row is a comparator and was not a selectable policy.\n\n"
    f"## Held-out eval result of the chosen policy\n\n| | Model ({POLICY_RANKING}) | Rule |\n|---|---|---|\n"
    f"| Lost sales flagged a lead time ahead | {policy_model_caught:.1%} | {policy_rule_caught:.1%} |\n"
    f"| Alerts / store / day | {policy_model_apsd:.1f} | {policy_rule_apsd:.1f} |\n"
    f"| Recoverable / yr (gross) | ${policy_recoverable:,.0f} | ${rule_policy_recoverable:,.0f} |\n"
    f"| Handling cost / yr | ${policy_handling_annual:,.0f} | ${policy_handling_annual:,.0f} |\n"
    f"| Net value / yr | ${policy_recoverable - policy_handling_annual:,.0f} | ${rule_policy_recoverable - policy_handling_annual:,.0f} |\n"
    f"| Model minus rule / yr | ${policy_recoverable - rule_policy_recoverable:,.0f} | |\n\n"
    f"Sensitivity (ranking over every in-stock row on the eval dates, including rows that cannot be credited): model "
    f"{pool_policy_pct:.1%} vs rule {pool_rule_policy_pct:.1%}.\n\n"
    "## Eval grid (for transparency, NOT used for selection)\n\n" + grid_md(eval_grid) + "\n")

# %% [markdown]
# ## Today's risk for every store-SKU → `gold.stockout_risk`

# %%
RISK_COLS = ["as_of_date", "store_id", "store_name", "region", "sku", "product_name", "category", "on_hand_eod",
             "inbound_within_lt", "forecast_daily", "avg_sales_last_7", "days_of_cover", "lead_time_days",
             "case_pack", "unit_price", "risk_score", "suggested_order_qty", "revenue_at_risk"]
today = ri[ri.as_of_date == max_date].copy()
today["at_risk"] = today.risk_score >= thr
try:
    spark.sql(f"ALTER TABLE {C}.gold.stockout_risk DROP ROW FILTER")  # re-applied below (and by 03_governance)
except Exception:
    pass
(spark.createDataFrame(today[RISK_COLS + ["at_risk"]]).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{C}.gold.stockout_risk"))
# Re-apply the regional row filter right away so the table is never left unfiltered if 03 does not run next.
try:
    spark.sql(f"ALTER TABLE {C}.gold.stockout_risk SET ROW FILTER {C}.gov.region_filter ON (region)")
    print("row filter re-applied on gold.stockout_risk (gov.region_filter ON region)")
except Exception as e:
    print(f"row filter NOT re-applied on gold.stockout_risk ({type(e).__name__}: {str(e).splitlines()[0][:200]}); "
          "03_governance applies it")
already_out_today = int((today.on_hand_eod == 0).sum())   # already stocked out: not preventable, not alert candidates
# Today's queue = the chosen policy: top POLICY_N in-stock rows per store by the chosen ranking.
cand = policy_queue(today[today.on_hand_eod > 0], POLICY_RANKING, POLICY_N, POLICY_THRESHOLD).copy()
cand["priority_score"] = priority_score(cand, POLICY_RANKING)
(spark.createDataFrame(cand[RISK_COLS + ["priority_score"]]).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{C}.ml.alert_candidates"))
at_risk_today = int(today.at_risk.sum())
at_risk_preventable_today = int((today.at_risk & (today.on_hand_eod > 0)).sum())
print(f"at-risk store-SKUs today: {at_risk_today:,} ({at_risk_preventable_today:,} still in stock); already out of stock: "
      f"{already_out_today:,}; alert candidates (policy: top {POLICY_N} in-stock per store by {POLICY_RANKING}"
      f"{', risk >= threshold' if POLICY_THRESHOLD else ''}): {len(cand)}")
today[today.at_risk].groupby(["region", "category"]).size().unstack(fill_value=0)

# %% [markdown]
# ## GenAI explanation per alert with `ai_query` → `gold.replenishment_alerts`

# %%
PROMPT_SQL = """format_string(
  'You are a grocery replenishment analyst writing to a store manager. Write exactly two short sentences explaining '
  || 'why this item is likely to stock out before the next delivery, using only the facts given. Then write one final '
  || 'line starting with "Action:" giving one specific action. Facts: store %s (%s region); product %s (%s); '
  || 'on hand %d units; inbound within lead time %d units; forecast %.1f units/day vs %.1f units/day sold last '
  || 'week; days of cover %.1f vs supplier lead time %d days; promotion in next 7 days: %s; max forecast '
  || 'temperature next 7 days: %s; late or overdue shipments: %d; suggested order %d units (case pack %d); '
  || 'revenue at risk $%.0f.',
  store_name, region, product_name, category, CAST(on_hand_eod AS INT), CAST(inbound_within_lt AS INT),
  forecast_daily, avg_sales_last_7, days_of_cover, CAST(lead_time_days AS INT),
  IF(promo_next_7 = 1, 'yes', 'no'),
  IF(max_temp_next_7 IS NULL, 'n/a', format_string('%.0fF', max_temp_next_7)), CAST(late_shipments AS INT),
  CAST(suggested_order_qty AS INT), CAST(case_pack AS INT), revenue_at_risk)"""
def llm_call(max_tokens):   # the endpoint counts hidden reasoning tokens against max_tokens, so the retry gets a bigger budget
    return f"ai_query('{LLM_ENDPOINT}', {PROMPT_SQL}, modelParameters => named_struct('max_tokens', {max_tokens}))"
BAD = ("(llm_explanation IS NULL OR trim(llm_explanation) = '' OR llm_explanation NOT LIKE '%Action:%' "
       "OR NOT (rtrim(llm_explanation) RLIKE '[.!?)]$'))")   # empty, missing action, or cut off mid-sentence
spark.sql(f"""
CREATE OR REPLACE TABLE {C}.gold.replenishment_alerts
COMMENT 'Top replenishment alerts for today with model risk, suggested order and an LLM explanation'
AS
WITH c AS (SELECT * FROM {C}.ml.alert_candidates),
ctx7 AS (
  SELECT f.store_id, f.sku, max(f.promo_flag) AS promo_next_7, max(f.max_temp_f) AS max_temp_next_7
  FROM {C}.ml.features_daily f JOIN c ON c.store_id = f.store_id AND c.sku = f.sku
  WHERE f.sale_date > c.as_of_date AND f.sale_date <= date_add(c.as_of_date, 7)
  GROUP BY ALL),
late AS (
  SELECT s.store_id, s.sku, count(*) AS late_shipments
  FROM {C}.silver.shipments s JOIN c ON c.store_id = s.store_id AND c.sku = s.sku
  WHERE s.promised_date <= c.as_of_date AND (s.actual_date IS NULL OR s.actual_date > c.as_of_date)
  GROUP BY ALL),
ctx AS (
  SELECT c.*, coalesce(ctx7.promo_next_7, 0) AS promo_next_7, ctx7.max_temp_next_7,
         coalesce(late.late_shipments, 0) AS late_shipments
  FROM c LEFT JOIN ctx7 USING (store_id, sku) LEFT JOIN late USING (store_id, sku)),
base AS (
  SELECT concat(store_id, '-', sku, '-', date_format(as_of_date, 'yyyyMMdd')) AS alert_id, ctx.*,
         'open' AS status, current_timestamp() AS created_at
  FROM ctx)
SELECT *, {llm_call(400)} AS llm_explanation FROM base
""")
A = f"{C}.gold.replenishment_alerts"
n_bad_initial = spark.sql(f"SELECT count(*) FROM {A} WHERE {BAD}").first()[0]
# retry bad rows once
spark.sql(f"""MERGE INTO {A} t USING (SELECT alert_id, {llm_call(1200)} AS e FROM {A} WHERE {BAD}) s
              ON t.alert_id = s.alert_id WHEN MATCHED THEN UPDATE SET t.llm_explanation = s.e""")
n_bad_after_retry = spark.sql(f"SELECT count(*) FROM {A} WHERE {BAD}").first()[0]
# templated fallback from the facts for anything still bad
spark.sql(f"""UPDATE {A} SET llm_explanation = format_string(
  'On hand %d units vs forecast %.1f/day over a %d-day lead time. Action: order %d units (case pack %d).',
  CAST(on_hand_eod AS INT), forecast_daily, CAST(lead_time_days AS INT), CAST(suggested_order_qty AS INT),
  CAST(case_pack AS INT)) WHERE {BAD}""")
n_bad_final = spark.sql(f"SELECT count(*) FROM {A} WHERE {BAD}").first()[0]
print(f"bad explanations after first pass: {n_bad_initial} | retried: {n_bad_initial} | still bad after retry "
      f"(templated fallback applied): {n_bad_after_retry} | bad after fallback: {n_bad_final}")
assert n_bad_final == 0
spark.sql(f"ALTER TABLE {A} ALTER COLUMN alert_id SET NOT NULL")
alerts = (spark.table(A).toPandas().sort_values(["priority_score", "alert_id"], ascending=[False, True])
          .reset_index(drop=True))
assert len(alerts) <= POLICY_N * n_stores and alerts.llm_explanation.notna().all()
assert (alerts.groupby("store_id").size() <= POLICY_N).all()
assert (alerts.llm_explanation.str.strip() != "").all() and alerts.llm_explanation.str.contains("Action:").all()
print(f"{len(alerts)} alerts written; null/empty/truncated explanations: 0")
for r in alerts.head(5).itertuples():
    print(f"\n[{r.alert_id}] {r.store_name} / {r.product_name} risk={r.risk_score:.2f} priority={r.priority_score:.2f} "
          f"order={r.suggested_order_qty}\n{r.llm_explanation}")

# %% [markdown]
# ## Baseline KPIs and impact summary (all numbers flow to the deck)

# %%
skus = spark.sql(f"SELECT count(DISTINCT sku) FROM {C}.gold.daily_store_sku").first()[0]
summary = {
    "stores": int(k.stores), "skus": int(skus), "days_of_history": int(k.days),
    "osa_baseline_pct": 1 - float(k.stockout_rate), "stockout_rate_pct": float(k.stockout_rate),
    "baseline_lost_sales_usd": float(k.lost_sales), "annual_lost_sales_usd": annual_lost,
    "tune_days": TUNE_DAYS, "eval_days": EVAL_DAYS,
    "alert_threshold": thr, "alert_precision_pct": prec, "alert_recall_pct": rec,
    "rule_precision_pct": rule_prec, "rule_recall_pct": rule_rec,
    "model_flag_rate_pct": model_flag_rate, "rule_flag_rate_pct": rule_flag_rate,
    "model_lost_sales_caught_at_rule_volume_pct": vm_lost_caught_pct,
    "rule_lost_sales_caught_at_model_volume_pct": rule_at_model_volume_pct,
    **{f"curve_{n}_at_{p}_pct": curve[p][i] for p in curve for i, n in enumerate(("model", "rule"))},
    "at_risk_today": at_risk_today, "at_risk_preventable_today": at_risk_preventable_today,
    "already_out_today": already_out_today,
    "explanations_retried": int(n_bad_initial), "explanations_fallback": int(n_bad_after_retry),
    # headline: the alert policy chosen on tune days (ranking + per-store queue size), reported on held-out eval days
    "policy_ranking": POLICY_RANKING, "policy_alerts_per_store_per_day": POLICY_N,
    "policy_risk_threshold_restriction": POLICY_THRESHOLD,
    "policy_tune_value_annual_usd": float(best.value_usd), "policy_tune_lost_sales_caught_pct": float(best.caught),
    "policy_model_lost_sales_caught_pct": policy_model_caught,
    "policy_rule_lost_sales_caught_pct": policy_rule_caught,
    "policy_eval_model_alerts_per_store_per_day": policy_model_apsd,
    "policy_eval_rule_alerts_per_store_per_day": policy_rule_apsd,
    "policy_all_rows_model_lost_sales_caught_pct": pool_policy_pct,
    "policy_all_rows_rule_lost_sales_caught_pct": pool_rule_policy_pct,
    "handling_cost_per_alert_usd": HANDLING_COST_USD,
    "policy_handling_cost_annual_usd": policy_handling_annual,
    "action_rate_assumption_pct": ACTION_RATE,
    "recoverable_annual_usd": policy_recoverable,
    "rule_recoverable_annual_usd_at_policy": rule_policy_recoverable,
    "policy_net_value_annual_usd": policy_recoverable - policy_handling_annual,
    "rule_policy_net_value_annual_usd": rule_policy_recoverable - policy_handling_annual,
    "osa_projected_pct": 1 - float(k.stockout_rate) * (1 - policy_model_caught * ACTION_RATE),
    "alerts_per_store_per_day_full": model_flags_per_day_full / n_stores,
    # secondary: the full threshold queue (every row at or above the threshold; larger than the app shows)
    "lost_sales_caught_pct": lost_caught_pct, "rule_lost_sales_caught_pct": rule_lost_caught_pct,
    "full_queue_recoverable_annual_usd": annual_lost * lost_caught_pct * ACTION_RATE,
    "full_queue_osa_projected_pct": 1 - float(k.stockout_rate) * (1 - lost_caught_pct * ACTION_RATE),
    "alerts_today": int(len(alerts)), "revenue_at_risk_today_usd": float(alerts.revenue_at_risk.sum()),
    "west_beverage_alerts_today": int(((alerts.region == "West") & (alerts.category == "Beverages")).sum()),
}

# %% [markdown]
# ## Validate the lost-sales estimate against generator ground truth (local run only)

# %%
truth_path = os.path.join(REPO_ROOT, "data", "_ground_truth", "true_demand.csv.gz")
if os.path.exists(truth_path):
    truth = pd.read_csv(truth_path, parse_dates=["sale_date"])
    so = spark.sql(f"SELECT store_id, sku, sale_date, units_sold, unit_price, est_lost_sales FROM {C}.gold.daily_store_sku WHERE stockout_flag").toPandas()
    so["sale_date"] = pd.to_datetime(so.sale_date)
    m = so.merge(truth, on=["store_id", "sku", "sale_date"])
    true_lost = float(((m.true_demand - m.units_sold).clip(lower=0) * m.unit_price).sum())
    summary["lost_sales_estimate_vs_truth_pct"] = float(m.est_lost_sales.sum()) / true_lost
    print(f"estimated lost sales ${m.est_lost_sales.sum():,.0f} vs true ${true_lost:,.0f} "
          f"({summary['lost_sales_estimate_vs_truth_pct']:.1%} of truth)")
print(json.dumps(summary, indent=2))
if LOCAL_EVIDENCE:
    with open(os.path.join(LOCAL_EVIDENCE, "impact_summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    with open(os.path.join(LOCAL_EVIDENCE, "policy_selection.md"), "w") as f:
        f.write(policy_md)
    with open(os.path.join(LOCAL_EVIDENCE, "volume_curve.md"), "w") as f:
        f.write("# Lost sales caught a full lead time ahead, at matched alert volume (held-out as-of dates)\n\n" + curve_md + "\n")
    with open(os.path.join(LOCAL_EVIDENCE, "alert_samples.md"), "w") as f:
        f.write(f"# Sample replenishment alerts with LLM explanations (endpoint `{LLM_ENDPOINT}`)\n\n")
        for r in alerts.head(10).itertuples():
            f.write(f"## {r.alert_id} — {r.store_name} ({r.region}) · {r.product_name}\n\n"
                    f"- priority ({POLICY_RANKING}) {r.priority_score:.2f}, risk {r.risk_score:.2f}, days of cover {r.days_of_cover:.1f} vs lead time {r.lead_time_days}d, "
                    f"suggested order {r.suggested_order_qty}, revenue at risk ${r.revenue_at_risk:,.0f}\n\n"
                    + "\n".join("> " + ln for ln in str(r.llm_explanation).strip().splitlines()) + "\n\n")
