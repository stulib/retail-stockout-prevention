# %% [markdown]
# # 01 · Train the FreshMart demand forecast
# Direct 7-day-horizon LightGBM model (lags ≥ 7 days) trained on in-stock store-SKU-days, compared with a
# seasonal-naive baseline (same weekday last week), tracked in MLflow and registered in Unity Catalog.

# %%
import os, sys
sys.path.insert(0, os.path.abspath(".."))
from src.nb_bootstrap import bootstrap
bootstrap(globals())   # defines spark (local Connect if needed), param(), CATALOG, REPO_ROOT, LOCAL_EVIDENCE

# %% [markdown]
# ## Build the feature table (Spark SQL, runs on serverless)

# %%
C = CATALOG
spark.sql(f"""
CREATE OR REPLACE TABLE {C}.ml.features_daily
COMMENT 'Daily store-SKU features for the 7-day demand forecast; includes 7 future days for scoring'
AS
WITH bounds AS (SELECT min(sale_date) AS d0, max(sale_date) AS d1 FROM {C}.gold.daily_store_sku),
pairs AS (SELECT DISTINCT store_id, sku FROM {C}.gold.daily_store_sku),
dates AS (SELECT explode(sequence(d0, date_add(d1, 7))) AS sale_date FROM bounds),
spine AS (SELECT p.store_id, p.sku, d.sale_date FROM pairs p CROSS JOIN dates d),
promo_exploded AS (
  SELECT pr.sku, st.store_id, explode(sequence(pr.start_date, pr.end_date)) AS sale_date
  FROM {C}.silver.promotions pr JOIN {C}.silver.stores st ON st.region = pr.region),
promo_days AS (SELECT DISTINCT sku, store_id, sale_date FROM promo_exploded),
base AS (
  SELECT sp.store_id, sp.sku, sp.sale_date, g.units_sold, g.stockout_flag,
         CASE WHEN pd.sku IS NOT NULL THEN 1 ELSE 0 END AS promo_flag
  FROM spine sp
  LEFT JOIN {C}.gold.daily_store_sku g
    ON g.store_id = sp.store_id AND g.sku = sp.sku AND g.sale_date = sp.sale_date
  LEFT JOIN promo_days pd
    ON pd.store_id = sp.store_id AND pd.sku = sp.sku AND pd.sale_date = sp.sale_date)
SELECT b.store_id, b.sku, b.sale_date, b.units_sold, b.stockout_flag, b.promo_flag,
  dayofweek(b.sale_date) AS dow,
  lag(b.units_sold, 7)  OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date) AS lag_7,
  lag(b.units_sold, 14) OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date) AS lag_14,
  lag(b.units_sold, 21) OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date) AS lag_21,
  lag(b.units_sold, 28) OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date) AS lag_28,
  avg(b.units_sold) OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date
                          ROWS BETWEEN 13 PRECEDING AND 7 PRECEDING) AS mean_7_asof,
  avg(b.units_sold) OVER (PARTITION BY b.store_id, b.sku ORDER BY b.sale_date
                          ROWS BETWEEN 34 PRECEDING AND 7 PRECEDING) AS mean_28_asof,
  w.max_temp_f, st.sq_ft, st.region, pr.category, pr.unit_price, pr.lead_time_days, pr.case_pack
FROM base b
JOIN {C}.silver.stores st ON st.store_id = b.store_id
JOIN {C}.silver.products pr ON pr.sku = b.sku
LEFT JOIN {C}.silver.weather w ON w.region = st.region AND w.weather_date = b.sale_date
""")
spark.sql(f"SELECT count(*) AS rows, min(sale_date) AS first_date, max(sale_date) AS last_date_incl_future FROM {C}.ml.features_daily").show()

# %% [markdown]
# ## Train / backtest split (last 28 observed days held out)

# %%
import datetime as dt
import numpy as np, pandas as pd
from src.forecast.features import FEATURES, RAW_COLUMNS, to_model_matrix
from src.forecast.metrics import wape, mape, bias

BACKTEST_DAYS = 28
max_date = spark.sql(f"SELECT max(sale_date) FROM {C}.gold.daily_store_sku").first()[0]
cutoff = max_date - dt.timedelta(days=BACKTEST_DAYS)
cols = ", ".join(["store_id", "sku", "sale_date", "units_sold"] + [c for c in RAW_COLUMNS if c not in ("category",)] + ["category"])
pdf = spark.sql(f"""
SELECT {cols} FROM {C}.ml.features_daily
WHERE units_sold IS NOT NULL AND NOT stockout_flag AND lag_28 IS NOT NULL AND sale_date <= DATE'{max_date}'
""").toPandas()
pdf["sale_date"] = pd.to_datetime(pdf.sale_date).dt.date
train, test = pdf[pdf.sale_date <= cutoff], pdf[pdf.sale_date > cutoff]
valid_start = cutoff - dt.timedelta(days=14)
fit, valid = train[train.sale_date <= valid_start], train[train.sale_date > valid_start]
print(f"max_date={max_date} cutoff={cutoff} train={len(train):,} test={len(test):,}")

# %%
import lightgbm as lgb
params = dict(objective="poisson", n_estimators=2000, learning_rate=0.05, num_leaves=63, min_child_samples=50,
              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=42, verbose=-1)
model = lgb.LGBMRegressor(**params)
model.fit(to_model_matrix(fit), fit.units_sold, eval_set=[(to_model_matrix(valid), valid.units_sold)],
          categorical_feature=["category_code", "dow"], callbacks=[lgb.early_stopping(50, verbose=False)])
pred = np.clip(model.predict(to_model_matrix(test)), 0, None)
baseline = test.lag_7.fillna(0).values
metrics = {
    "wape_model": wape(test.units_sold, pred), "wape_baseline": wape(test.units_sold, baseline),
    "mape_model": mape(test.units_sold, pred), "mape_baseline": mape(test.units_sold, baseline),
    "bias_model": bias(test.units_sold, pred), "best_iteration": int(model.best_iteration_ or params["n_estimators"]),
}
metrics["wape_improvement_pct"] = 1 - metrics["wape_model"] / metrics["wape_baseline"]
pd.Series(metrics)

# %% [markdown]
# ## Residual scale per category (drives the stockout probability)
# σ_daily = k_category × √forecast, where k = std(residual / √max(pred, 0.25)) on the VALIDATION window
# (cutoff-14, cutoff], not the held-out test window, so the downstream risk backtest is not calibrated on its own data.

# %%
pred_valid = np.clip(model.predict(to_model_matrix(valid)), 0, None)
scale = (valid.assign(r=(valid.units_sold - pred_valid) / np.sqrt(np.maximum(pred_valid, 0.25)))
             .groupby("category").r.std().rename("k").reset_index())
spark.createDataFrame(scale).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{C}.ml.forecast_residual_scale")
scale

# %% [markdown]
# ## Log to MLflow and register in Unity Catalog

# %%
import json, mlflow
from mlflow import MlflowClient
from mlflow.models import infer_signature
from databricks.sdk import WorkspaceClient

mlflow.set_tracking_uri("databricks")
mlflow.set_registry_uri("databricks-uc")
me = WorkspaceClient().current_user.me().user_name
mlflow.set_experiment(f"/Users/{me}/freshmart-demand-forecast")
MODEL_NAME = f"{C}.ml.demand_forecast"
X_test = to_model_matrix(test)
with mlflow.start_run(run_name="lgbm_poisson_direct7") as run:
    mlflow.log_params({**params, "features": ",".join(FEATURES), "cutoff_date": str(cutoff), "backtest_days": BACKTEST_DAYS})
    mlflow.log_metrics({k: float(v) for k, v in metrics.items()})
    mlflow.log_dict(dict(zip(FEATURES, map(int, model.feature_importances_))), "feature_importance.json")
    info = mlflow.lightgbm.log_model(model, name="model", signature=infer_signature(X_test.head(100), pred[:100]),
                                     input_example=X_test.head(5), registered_model_name=MODEL_NAME)
client = MlflowClient()
version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL_NAME}'"))
client.set_registered_model_alias(MODEL_NAME, "champion", version)
summary = {**{k: float(v) for k, v in metrics.items()}, "train_rows": len(train), "test_rows": len(test),
           "cutoff_date": str(cutoff), "max_date": str(max_date), "run_id": run.info.run_id, "model_version": version}
print(json.dumps(summary, indent=2))
print("feature importance:", dict(sorted(zip(FEATURES, map(int, model.feature_importances_)), key=lambda x: -x[1])))
if LOCAL_EVIDENCE:
    with open(os.path.join(LOCAL_EVIDENCE, "forecast_metrics.json"), "w") as f:
        json.dump(summary, f, indent=2)
