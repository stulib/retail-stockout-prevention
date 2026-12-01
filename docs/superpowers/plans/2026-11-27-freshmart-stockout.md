# FreshMart Stockout Prevention Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an end-to-end Databricks prototype (Lakeflow → Unity Catalog → ML/GenAI → Lakebase → Genie → Databricks App) that predicts and explains grocery stockouts for a fictional 50-store chain, with all execution evidence committed as text, plus a business deck.

**Architecture:** A seeded local generator lands raw files in a UC Volume; a serverless Lakeflow Declarative Pipeline builds bronze/silver/gold with expectations. Locally executed notebooks (Databricks Connect, serverless) train a LightGBM forecast registered in UC, score stockout risk, explain alerts with `ai_query`, apply UC governance, and sync alerts to Lakebase where a Streamlit Databricks App reads them and writes manager actions back. Genie answers natural-language questions over gold tables. One Databricks Asset Bundle packages pipeline, Lakebase instance, job, and app.

**Tech Stack:** Python 3.12 (uv), numpy/pandas/scipy, LightGBM, MLflow 3 (UC registry), Databricks Connect (serverless), Databricks SDK, Lakeflow Declarative Pipelines (`pyspark.pipelines`), Lakebase Postgres (psycopg 3), Genie API, Streamlit on Databricks Apps, Databricks CLI bundles, jupytext + nbconvert, Marp CLI (deck PDF), pytest.

**Spec:** `docs/superpowers/specs/2026-11-27-freshmart-stockout-design.md`

## Deviations from spec (deliberate, recorded here and in README)

- Notebook order is `01_train_forecast`, `02_score_and_explain`, `03_governance`, `04_lakebase_and_loop`. Governance runs after scoring because row filters/masks are applied to notebook-owned tables (pipeline MVs can't take `ALTER TABLE ... SET ROW FILTER`).
- A small `weather` feed is added (needed for the spec's heat feature). It includes 7 days of "forecast" rows, with a heat wave in the West region during the forecast window.
- Forecast lags start at 7 days (direct 7-day-horizon model), so one model serves days 1–7 honestly. The spec's `lag_1` is dropped.
- Synthetic start date is 2026-02-01 (180 days → ends 2026-07-30), so "today" lands in summer.
- The Lakebase instance is a bundle resource. The database catalog and synced table are created in notebook 04, because the synced table's source must exist first.
- The synced alerts table carries no UC row filter: synced tables don't inherit UC policies. The app is the access boundary there; the README documents this.

## Global Constraints

- Python `>=3.12,<3.13` via `uv`. Never use system Python 3.14 for Databricks Connect.
- Catalog `freshmart`; schemas `raw`, `bronze`, `silver`, `gold`, `ml`, `ops`, `gov`; volume `freshmart.raw.landing`.
- UC model name `freshmart.ml.demand_forecast`, alias `champion`.
- Lakebase instance `freshmart-lb`, Postgres database `freshmart`, UC database catalog `freshmart_ops`, synced table `freshmart_ops.public.replenishment_alerts_synced`, native table `app.alert_actions`.
- App name `freshmart-replenishment`; Genie space title `FreshMart Replenishment`.
- Synthetic data only. No customer data, names, or identifiers.
- No secrets, tokens, workspace hostnames, workspace IDs, or `@databricks.com` emails in committed files. `scripts/scrub_outputs.py --check` must pass before any push.
- All SQL/DDL idempotent (`CREATE OR REPLACE` / `IF NOT EXISTS`).
- Every deck number comes from `evidence/*.json` produced by the run.
- Commits end with `Co-authored-by: Isaac <no-reply@databricks.com>`.
- Environment config lives in `.env` (git-ignored): `DATABRICKS_CONFIG_PROFILE`, `DATABRICKS_WAREHOUSE_ID`, `LLM_ENDPOINT`. Load it with `set -a; source .env; set +a`.

## Review Focus

1. Zero or near-zero forecast and zero sigma in the risk math must yield finite values (no NaN/inf reaching Delta, Lakebase, or Genie). Pinned in Task 3 tests.
2. Unknown actions, or "adjust" with a missing or ≤0 quantity, must be rejected before any DB write. Pinned in Task 4 tests.
3. Repeated actions on the same alert: the latest action wins in the app queue and the KPIs. Pinned in Task 4 (SQL ordering test) and in a Task 10 assertion cell.
4. User-chosen filter values in the app must be passed as SQL parameters, never interpolated. Pinned in Task 4 tests.
5. A public repo could leak the workspace host, Lakebase DNS, workspace ID, or employee email through notebook outputs. Pinned by the Task 1 scrub tests and the Task 15 `--check` gate.

---

## File Structure

```
pyproject.toml, .gitignore, .env (ignored), README.md
databricks.yml
resources/pipeline.yml, lakebase.yml, jobs.yml, app.yml
src/__init__.py
src/data_gen/__init__.py, generate.py         # synthetic feeds + landing writer
src/pipeline/bronze.py, silver.py, gold.py      # Lakeflow Declarative Pipeline
src/forecast/__init__.py, features.py, metrics.py
src/risk/__init__.py, risk.py                  # risk / order math, threshold choice
app/__init__.py, backend.py, app.py, app.yaml, requirements.txt
notebooks/src/0X_*.py (jupytext percent source) -> notebooks/0X_*.ipynb (executed)
scripts/sqlrun.py, sql/setup_uc.sql, dump_evidence.py, create_genie_space.py,
        grant_app_access.py, app_smoke.py, summarize_job_run.py, render_deck.py,
        scrub_outputs.py, run_notebooks.sh
tests/test_generator.py, test_risk.py, test_forecast.py, test_backend.py,
      test_sqlrun.py, test_scrub.py, test_render_deck.py
evidence/   (generated)
deck/template.md -> deck/FreshMart_Stockout_Prevention.md (+ .pdf)
```

---

### Task 1: Project scaffold, environment, and output scrubber

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `src/__init__.py`, `src/data_gen/__init__.py`, `src/forecast/__init__.py`, `src/risk/__init__.py`, `app/__init__.py`, `scripts/scrub_outputs.py`
- Test: `tests/test_scrub.py`

**Interfaces:**
- Produces: `scrub_text(text: str) -> str`, `find_leaks(text: str) -> list[str]`; CLI `python scripts/scrub_outputs.py [--check|--fix] [paths...]` (default paths: `notebooks evidence deck README.md`). `--check` exits 1 on any leak.

- [ ] **Step 1: Write `pyproject.toml` and `.gitignore`**

```toml
[project]
name = "freshmart-stockout"
version = "0.1.0"
requires-python = ">=3.12,<3.13"
dependencies = [
  "numpy>=1.26", "pandas>=2.2", "scipy>=1.13", "lightgbm>=4.5",
  "mlflow[databricks]>=3.1", "databricks-sdk>=0.60",
  "databricks-connect>=17,<18", "psycopg[binary]>=3.2", "streamlit>=1.40",
]

[dependency-groups]
dev = ["pytest>=8", "jupytext>=1.16", "nbconvert>=7.16", "ipykernel>=6.29"]

[tool.uv]
package = false

[tool.pytest.ini_options]
pythonpath = ["."]
testpaths = ["tests"]
```

```gitignore
.venv/
__pycache__/
*.pyc
.pytest_cache/
.env
.state/
.databricks/
data/
node_modules/
```

- [ ] **Step 2: Create the env and empty packages**

Run:
```bash
brew install libomp            # LightGBM runtime on macOS
uv venv --python 3.12 && uv sync
mkdir -p src/data_gen src/forecast src/risk src/pipeline app scripts/sql tests notebooks/src evidence deck resources
touch src/__init__.py src/data_gen/__init__.py src/forecast/__init__.py src/risk/__init__.py app/__init__.py
uv run python -c "import lightgbm, mlflow, databricks.connect; print('ok')"
```
Expected: `ok`. If `databricks-connect` resolution fails, pin to the newest `17.x` that `uv` offers.

- [ ] **Step 3: Write the failing scrub test** (`tests/test_scrub.py`)

```python
from scripts.scrub_outputs import find_leaks, scrub_text

SAMPLE = (
    "Run link https://dbc-a1b2c3d4-e5f6.cloud.databricks.com/ml/experiments/12?o=1234567890123 "
    "host instance-9f8e.database.cloud.databricks.com user first.last@databricks.com "
    "and adb-123.4.azuredatabricks.net; synthetic manager.s001@freshmart.example stays"
)

def test_scrub_replaces_hosts_ids_and_employee_emails():
    out = scrub_text(SAMPLE)
    assert "cloud.databricks.com" not in out
    assert "azuredatabricks.net" not in out
    assert "@databricks.com" not in out
    assert "1234567890123" not in out
    assert "manager.s001@freshmart.example" in out
    assert "<workspace-host>" in out and "<user>" in out

def test_find_leaks_detects_and_clean_text_passes():
    assert len(find_leaks(SAMPLE)) >= 4
    assert find_leaks(scrub_text(SAMPLE)) == []
```

- [ ] **Step 4: Run it to verify it fails**

Run: `uv run pytest tests/test_scrub.py -v`
Expected: FAIL (`ModuleNotFoundError: scripts.scrub_outputs`). Also `touch scripts/__init__.py` so `scripts` is importable.

- [ ] **Step 5: Implement `scripts/scrub_outputs.py`**

```python
"""Remove workspace hosts, workspace IDs, and employee emails from committed outputs."""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

PATTERNS: list[tuple[re.Pattern, str]] = [
    (re.compile(r"[A-Za-z0-9.-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)"),
     "<workspace-host>"),
    (re.compile(r"[A-Za-z0-9._%+-]+@databricks\.com"), "<user>"),
    (re.compile(r"\bo=\d{6,}\b"), "o=<workspace-id>"),
]
DEFAULT_PATHS = ["notebooks", "evidence", "deck", "README.md"]
SUFFIXES = {".ipynb", ".md", ".json", ".log", ".txt", ".py", ".yml", ".yaml"}


def scrub_text(text: str) -> str:
    for pattern, repl in PATTERNS:
        text = pattern.sub(repl, text)
    return text


def find_leaks(text: str) -> list[str]:
    return [m.group(0) for pattern, _ in PATTERNS for m in pattern.finditer(text)]


def iter_files(paths: list[str]):
    for p in map(Path, paths):
        if p.is_file():
            yield p
        elif p.is_dir():
            yield from (f for f in p.rglob("*") if f.is_file() and f.suffix in SUFFIXES)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--fix", action="store_true")
    ap.add_argument("paths", nargs="*", default=DEFAULT_PATHS)
    args = ap.parse_args(argv)
    leaks = 0
    for f in iter_files(args.paths):
        text = f.read_text(errors="ignore")
        found = find_leaks(text)
        if not found:
            continue
        if args.fix:
            f.write_text(scrub_text(text))
            print(f"scrubbed {len(found)} in {f}")
        else:
            leaks += len(found)
            print(f"LEAK {f}: {sorted(set(found))[:5]}")
    return 1 if (args.check and leaks) else 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `uv run pytest tests/test_scrub.py -v`
Expected: 2 passed.

- [ ] **Step 7: Commit**

```bash
git add pyproject.toml uv.lock .gitignore src app scripts tests
git commit -m "chore: scaffold project env and output scrubber

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 2: Synthetic data generator

**Files:**
- Create: `src/data_gen/generate.py`
- Test: `tests/test_generator.py`

**Interfaces:**
- Produces: `generate(n_stores=50, n_skus=500, n_days=180, seed=42, start_date="2026-02-01", order_up_to_extra_days=2) -> GenerationResult`. `GenerationResult.frames` keys: `pos_sales, inventory, shipments, promotions, weather, stores, products, true_demand`. `GenerationResult.dirty_counts` keys: `null_sku, negative_units, unknown_store`.
- Produces: `write_landing(result, out_dir: Path, duplicate_inventory_day=10) -> dict[str, int]`. It writes `out_dir/landing/<feed>/...` and `out_dir/_ground_truth/true_demand.csv.gz`.
- Column contracts (used by the pipeline in Task 6):
  - `pos_sales(sale_date, store_id, sku, units_sold, unit_price, promo_flag)`
  - `inventory(snapshot_date, store_id, sku, on_hand_eod, on_order)`
  - `shipments(po_id, store_id, sku, order_date, promised_date, actual_date, qty)`
  - `promotions(promo_id, sku, region, start_date, end_date, discount_pct)`
  - `weather(weather_date, region, max_temp_f)`
  - `stores(store_id, store_name, region, sq_ft, store_manager_email)`
  - `products(sku, product_name, category, case_pack, unit_cost, unit_price, lead_time_days)`
  - `true_demand(sale_date, store_id, sku, true_demand)`
- CLI: `python -m src.data_gen.generate --stores 50 --skus 500 --days 180 --seed 42 --out data`

- [ ] **Step 1: Write the failing tests** (`tests/test_generator.py`)

```python
import pandas as pd
from src.data_gen.generate import UNKNOWN_STORE, generate, write_landing

SMALL = dict(n_stores=4, n_skus=40, n_days=60, seed=7)


def test_deterministic_with_seed():
    a, b = generate(**SMALL), generate(**SMALL)
    pd.testing.assert_frame_equal(a.frames["pos_sales"], b.frames["pos_sales"])


def test_sales_never_exceed_demand_and_stock_never_negative():
    r = generate(**SMALL)
    pos = r.frames["pos_sales"]
    clean = pos[pos.sku.notna() & (pos.units_sold >= 0) & (pos.store_id != UNKNOWN_STORE)]
    m = clean.merge(r.frames["true_demand"], on=["sale_date", "store_id", "sku"])
    assert len(m) == len(clean)
    assert (m.units_sold <= m.true_demand).all()
    assert (r.frames["inventory"].on_hand_eod >= 0).all()


def test_stockouts_happen_but_not_everywhere():
    inv = generate(**SMALL).frames["inventory"]
    rate = (inv.on_hand_eod == 0).mean()
    assert 0.01 < rate < 0.30, rate


def test_dirty_rows_injected_and_counted():
    r = generate(**SMALL)
    pos, c = r.frames["pos_sales"], r.dirty_counts
    assert c["null_sku"] >= 1
    assert pos.sku.isna().sum() == c["null_sku"]
    assert (pos.units_sold < 0).sum() == c["negative_units"]
    assert (pos.store_id == UNKNOWN_STORE).sum() == c["unknown_store"]


def test_tiny_scale_runs():
    r = generate(n_stores=1, n_skus=1, n_days=14, seed=1)
    assert len(r.frames["inventory"]) == 14


def test_weather_includes_forecast_days_and_heatwave():
    r = generate(**SMALL)
    w = r.frames["weather"]
    assert w.weather_date.nunique() == SMALL["n_days"] + 7
    fc = w[(w.region == "West") & (w.weather_date > w.weather_date.min() + pd.Timedelta(days=SMALL["n_days"] - 1))]
    assert (fc.max_temp_f >= 95).sum() >= 3


def test_write_landing_layout(tmp_path):
    r = generate(n_stores=2, n_skus=5, n_days=12, seed=3)
    write_landing(r, tmp_path, duplicate_inventory_day=3)
    land = tmp_path / "landing"
    assert len(list((land / "pos_sales").glob("*.csv.gz"))) == 12
    assert len(list((land / "inventory").glob("*.json.gz"))) == 13
    assert len(list((land / "inventory").glob("*_resend.json.gz"))) == 1
    for feed in ["shipments", "promotions", "weather", "stores", "products"]:
        assert (land / feed / f"{feed}.csv.gz").exists()
    assert (tmp_path / "_ground_truth" / "true_demand.csv.gz").exists()
    head = pd.read_csv(land / "stores" / "stores.csv.gz")
    assert "review_weekday" not in head.columns
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_generator.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/data_gen/generate.py`**

```python
"""Seeded synthetic data generator for the FreshMart stockout-prevention prototype.

Produces the raw feeds a grocery retailer lands daily (POS, inventory snapshots,
shipments, promotions, weather, store and product masters). A naive weekly
replenishment policy (no safety stock, blind to promos and weather) creates
realistic stockouts. A small amount of dirty data is injected for pipeline
expectations to catch. True (uncensored) demand is written separately, for
validation only.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

REGIONS = ["Northeast", "Southeast", "Midwest", "West"]
# name, share, log-mean base demand, case packs, unit cost range, lead time range (days)
CATEGORIES = [
    ("Fresh", 0.25, 1.6, (6, 12), (1.5, 6.0), (1, 2)),
    ("Dairy", 0.20, 1.5, (6, 12), (1.0, 5.0), (2, 3)),
    ("Beverages", 0.20, 1.3, (12, 24), (0.8, 3.0), (3, 5)),
    ("Dry Goods", 0.20, 0.9, (12, 24), (1.0, 6.0), (4, 7)),
    ("Household", 0.15, 0.5, (6, 12), (2.0, 10.0), (5, 8)),
]
DOW_LIFT = np.array([0.90, 0.85, 0.90, 0.95, 1.10, 1.30, 1.20])  # Monday..Sunday
PROMO_LIFT = 1.8
HEAT_LIFT = 1.8
HEAT_THRESHOLD_F = 92
FORECAST_DAYS = 7
HEATWAVE_REGION = "West"
UNKNOWN_STORE = "S999"


@dataclass
class GenerationResult:
    frames: dict[str, pd.DataFrame]
    dirty_counts: dict[str, int] = field(default_factory=dict)


def make_stores(n: int, rng: np.random.Generator) -> pd.DataFrame:
    ids = [f"S{i:03d}" for i in range(1, n + 1)]
    return pd.DataFrame({
        "store_id": ids,
        "store_name": [f"FreshMart #{i}" for i in range(1, n + 1)],
        "region": [REGIONS[i % len(REGIONS)] for i in range(n)],
        "sq_ft": (rng.uniform(0.6, 1.6, n) * 30000).round(-2).astype(int),
        "store_manager_email": [f"manager.{s.lower()}@freshmart.example" for s in ids],
        "review_weekday": rng.integers(0, 7, n),
    })


def make_products(n: int, rng: np.random.Generator) -> pd.DataFrame:
    shares = np.array([c[1] for c in CATEGORIES])
    shares = shares / shares.sum()
    cat_idx = rng.choice(len(CATEGORIES), size=n, p=shares)
    rows = []
    for i, ci in enumerate(cat_idx, start=1):
        name, _, log_mean, packs, cost_rng, lt_rng = CATEGORIES[ci]
        cost = round(float(rng.uniform(*cost_rng)), 2)
        rows.append({
            "sku": f"P{i:04d}",
            "product_name": f"{name} item {i:04d}",
            "category": name,
            "case_pack": int(rng.choice(packs)),
            "unit_cost": cost,
            "unit_price": round(cost * 1.35, 2),
            "lead_time_days": int(rng.integers(lt_rng[0], lt_rng[1] + 1)),
            "base_daily_demand": float(rng.lognormal(log_mean, 0.6)),
        })
    return pd.DataFrame(rows)


def make_weather(dates: pd.DatetimeIndex, n_hist_days: int, rng: np.random.Generator) -> pd.DataFrame:
    frames = []
    doy = dates.dayofyear.values
    summer = np.nonzero(np.isin(dates.month.values, [6, 7, 8]) & (np.arange(len(dates)) < n_hist_days))[0]
    for region in REGIONS:
        temp = 70 + 15 * np.sin((doy - 110) / 365 * 2 * np.pi) + rng.normal(0, 4, len(dates))
        if len(summer):
            hot = rng.choice(summer, size=min(6, len(summer)), replace=False)
            temp[hot] = rng.uniform(94, 101, len(hot))
        if region == HEATWAVE_REGION:
            wave = [i for i in range(n_hist_days + 2, n_hist_days + 5) if i < len(dates)]
            temp[wave] = rng.uniform(96, 102, len(wave))
        frames.append(pd.DataFrame({"weather_date": dates, "region": region, "max_temp_f": temp.round(1)}))
    return pd.concat(frames, ignore_index=True)


def make_promotions(products: pd.DataFrame, n_days: int, start: pd.Timestamp,
                    rng: np.random.Generator) -> pd.DataFrame:
    n = max(1, len(products) * len(REGIONS))
    starts = rng.integers(0, max(1, n_days - 7), n)
    return pd.DataFrame({
        "promo_id": [f"PR{i:05d}" for i in range(1, n + 1)],
        "sku": rng.choice(products.sku.values, n),
        "region": rng.choice(REGIONS, n),
        "start_date": [start + pd.Timedelta(days=int(s)) for s in starts],
        "end_date": [start + pd.Timedelta(days=int(s) + 6) for s in starts],
        "discount_pct": rng.choice([0.1, 0.2, 0.3], n),
    })


def simulate(stores, products, promotions, weather, start, n_days, rng,
             order_up_to_extra_days=2) -> dict[str, pd.DataFrame]:
    S, P = len(stores), len(products)
    base = (stores.sq_ft.values[:, None] / 30000.0) * products.base_daily_demand.values[None, :]
    lt = np.broadcast_to(products.lead_time_days.values[None, :], (S, P))
    case = np.broadcast_to(products.case_pack.values[None, :], (S, P))
    price = products.unit_price.values[None, :]
    is_bev = (products.category.values == "Beverages")[None, :]
    store_region = stores.region.values
    sku_idx = {s: j for j, s in enumerate(products.sku)}

    discount = np.zeros((n_days, S, P), dtype=np.float32)
    for pr in promotions.itertuples():
        d0, d1 = (pr.start_date - start).days, (pr.end_date - start).days
        smask = store_region == pr.region
        discount[max(d0, 0):min(d1, n_days - 1) + 1, smask, sku_idx[pr.sku]] = pr.discount_pct
    hot = weather.pivot(index="weather_date", columns="region", values="max_temp_f") >= HEAT_THRESHOLD_F

    horizon = n_days + int(products.lead_time_days.max()) + 8
    arrivals = np.zeros((horizon, S, P))
    on_hand = np.ceil(base * 10)
    n = n_days * S * P
    out = {k: np.empty(n) for k in ("units_sold", "true_demand", "on_hand_eod", "on_order",
                                    "unit_price", "promo_flag")}
    ships = []
    review = stores.review_weekday.values
    for d in range(n_days):
        date = start + pd.Timedelta(days=d)
        on_hand += arrivals[d]
        promo = discount[d] > 0
        hot_today = hot.loc[date, store_region].values[:, None] & is_bev
        lam = (base * DOW_LIFT[date.weekday()] * np.where(promo, PROMO_LIFT, 1.0)
               * np.where(hot_today, HEAT_LIFT, 1.0))
        demand = rng.poisson(lam)
        sold = np.minimum(demand, on_hand)
        on_hand -= sold
        on_order = arrivals[d + 1:].sum(axis=0)
        # Naive weekly review: ignores promos and weather, no safety stock.
        reviewing = (review == date.weekday())[:, None]
        position = on_hand + on_order
        need = reviewing & (position < base * (lt + 3))
        if need.any():
            target = base * (lt + 7 + order_up_to_extra_days)
            qty = np.ceil(np.maximum(target - position, 0) / case) * case
            si, pj = np.nonzero(need & (qty > 0))
            q = qty[si, pj]
            delay = np.where(rng.random(len(si)) < 0.08, rng.integers(2, 5, len(si)), 0)
            promised = d + lt[si, pj]
            actual = promised + delay
            np.add.at(arrivals, (actual, si, pj), q)
            ships.append((np.full(len(si), d), si, pj, promised, actual, q))
            on_order = arrivals[d + 1:].sum(axis=0)
        sl = slice(d * S * P, (d + 1) * S * P)
        out["units_sold"][sl] = sold.ravel()
        out["true_demand"][sl] = demand.ravel()
        out["on_hand_eod"][sl] = on_hand.ravel()
        out["on_order"][sl] = on_order.ravel()
        out["unit_price"][sl] = (price * (1 - discount[d])).ravel()
        out["promo_flag"][sl] = promo.ravel()

    dates = pd.date_range(start, periods=n_days, freq="D")
    key = {
        "store_id": np.tile(np.repeat(stores.store_id.values, P), n_days),
        "sku": np.tile(np.tile(products.sku.values, S), n_days),
    }
    day = np.repeat(dates.values, S * P)
    pos = pd.DataFrame({"sale_date": day, **key,
                        "units_sold": out["units_sold"].astype(int),
                        "unit_price": out["unit_price"].round(2),
                        "promo_flag": out["promo_flag"].astype(int)})
    inv = pd.DataFrame({"snapshot_date": day, **key,
                        "on_hand_eod": out["on_hand_eod"].astype(int),
                        "on_order": out["on_order"].astype(int)})
    truth = pd.DataFrame({"sale_date": day, **key, "true_demand": out["true_demand"].astype(int)})

    if ships:
        od, si, pj, pr_d, ac_d, q = (np.concatenate(x) for x in zip(*ships))
    else:
        od = si = pj = pr_d = ac_d = q = np.array([], dtype=int)
    to_date = lambda arr: start + pd.to_timedelta(arr, unit="D")  # noqa: E731
    actual_date = pd.Series(to_date(ac_d)).where(ac_d < n_days)
    shipments = pd.DataFrame({
        "po_id": [f"PO{i:07d}" for i in range(1, len(od) + 1)],
        "store_id": stores.store_id.values[si.astype(int)],
        "sku": products.sku.values[pj.astype(int)],
        "order_date": to_date(od), "promised_date": to_date(pr_d),
        "actual_date": actual_date.values, "qty": q.astype(int),
    })
    return {"pos_sales": pos, "inventory": inv, "true_demand": truth, "shipments": shipments}


def inject_dirty(pos: pd.DataFrame, rng: np.random.Generator, rate: float = 0.0005):
    pos = pos.copy()
    n = len(pos)
    k = max(1, int(n * rate))
    k = min(k, n // 3) or 1
    idx = rng.choice(n, size=min(3 * k, n), replace=False)
    null_idx, neg_idx, unk_idx = idx[:k], idx[k:2 * k], idx[2 * k:3 * k]
    pos["sku"] = pos["sku"].astype(object)
    pos.loc[null_idx, "sku"] = None
    pos.loc[neg_idx, "units_sold"] = -(pos.loc[neg_idx, "units_sold"] + 1)
    pos.loc[unk_idx, "store_id"] = UNKNOWN_STORE
    return pos, {"null_sku": len(null_idx), "negative_units": len(neg_idx), "unknown_store": len(unk_idx)}


def generate(n_stores=50, n_skus=500, n_days=180, seed=42, start_date="2026-02-01",
             order_up_to_extra_days=2) -> GenerationResult:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp(start_date)
    stores = make_stores(n_stores, rng)
    products = make_products(n_skus, rng)
    weather = make_weather(pd.date_range(start, periods=n_days + FORECAST_DAYS, freq="D"), n_days, rng)
    promotions = make_promotions(products, n_days, start, rng)
    sim = simulate(stores, products, promotions, weather, start, n_days, rng, order_up_to_extra_days)
    pos, dirty = inject_dirty(sim["pos_sales"], rng)
    frames = {
        "pos_sales": pos, "inventory": sim["inventory"], "shipments": sim["shipments"],
        "promotions": promotions, "weather": weather,
        "stores": stores.drop(columns=["review_weekday"]),
        "products": products.drop(columns=["base_daily_demand"]),
        "true_demand": sim["true_demand"],
    }
    return GenerationResult(frames=frames, dirty_counts=dirty)


def _datestr(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[c]):
            df[c] = df[c].dt.strftime("%Y-%m-%d")
    return df


def write_landing(result: GenerationResult, out_dir: Path, duplicate_inventory_day: int = 10) -> dict[str, int]:
    out_dir = Path(out_dir)
    landing, truth = out_dir / "landing", out_dir / "_ground_truth"
    f = result.frames
    counts: dict[str, int] = {}
    (landing / "pos_sales").mkdir(parents=True, exist_ok=True)
    for d, chunk in f["pos_sales"].groupby("sale_date"):
        _datestr(chunk).to_csv(landing / "pos_sales" / f"pos_sales_{d:%Y-%m-%d}.csv.gz", index=False)
    (landing / "inventory").mkdir(parents=True, exist_ok=True)
    for i, (d, chunk) in enumerate(f["inventory"].groupby("snapshot_date")):
        body = _datestr(chunk)
        body.to_json(landing / "inventory" / f"inventory_{d:%Y-%m-%d}.json.gz", orient="records", lines=True)
        if i == duplicate_inventory_day:
            body.to_json(landing / "inventory" / f"inventory_{d:%Y-%m-%d}_resend.json.gz",
                         orient="records", lines=True)
    for feed in ["shipments", "promotions", "weather", "stores", "products"]:
        (landing / feed).mkdir(parents=True, exist_ok=True)
        _datestr(f[feed]).to_csv(landing / feed / f"{feed}.csv.gz", index=False)
    truth.mkdir(parents=True, exist_ok=True)
    _datestr(f["true_demand"]).to_csv(truth / "true_demand.csv.gz", index=False)
    for k, v in f.items():
        counts[k] = len(v)
    return counts


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stores", type=int, default=50)
    ap.add_argument("--skus", type=int, default=500)
    ap.add_argument("--days", type=int, default=180)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--start-date", default="2026-02-01")
    ap.add_argument("--out", default="data")
    a = ap.parse_args()
    r = generate(a.stores, a.skus, a.days, a.seed, a.start_date)
    counts = write_landing(r, Path(a.out))
    inv = r.frames["inventory"]
    print("rows per feed:", counts)
    print("dirty rows injected:", r.dirty_counts)
    print(f"stockout store-sku-days: {(inv.on_hand_eod == 0).mean():.2%}")
    print(f"date range: {inv.snapshot_date.min():%Y-%m-%d} .. {inv.snapshot_date.max():%Y-%m-%d}")


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_generator.py -v`
Expected: 7 passed. If `test_stockouts_happen_but_not_everywhere` fails, tune `order_up_to_extra_days`: lower it raises the stockout rate, higher lowers it. Keep the full-scale rate in roughly the 4–10% band (checked in Task 5).

- [ ] **Step 5: Commit**

```bash
git add src/data_gen tests/test_generator.py
git commit -m "feat: seeded synthetic grocery data generator

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 3: Forecast helpers and risk math

**Files:**
- Create: `src/forecast/features.py`, `src/forecast/metrics.py`, `src/risk/risk.py`
- Test: `tests/test_forecast.py`, `tests/test_risk.py`

**Interfaces:**
- Produces in `src.forecast.features`: `CATEGORY_CODES: dict[str,int]`, `FEATURES: list[str]`, `RAW_COLUMNS: list[str]` (feature-table columns needed to build `FEATURES`), `to_model_matrix(pdf) -> pd.DataFrame`.
- Produces in `src.forecast.metrics`: `wape(y, yhat) -> float`, `mape(y, yhat) -> float` (ignores y==0), `bias(y, yhat) -> float`.
- Produces in `src.risk.risk` (all numpy-vectorized, finite outputs):
  - `days_of_cover(available, forecast_daily) -> ndarray` (capped at 999)
  - `stockout_probability(available, mean_demand, sigma) -> ndarray`
  - `safety_stock(sigma_daily, lead_time_days, z=1.65)`
  - `ceil_to_case_pack(qty, case_pack) -> ndarray[int]`
  - `suggested_order_qty(available, forecast_daily, sigma_daily, lead_time_days, case_pack, review_period_days=7, z=1.65) -> ndarray[int]`
  - `precision_recall(pred, labels) -> (precision, recall)`
  - `choose_threshold(scores, labels, min_precision=0.5) -> (threshold, precision, recall)`

- [ ] **Step 1: Write failing tests**

`tests/test_forecast.py`:
```python
import numpy as np
import pandas as pd
from src.forecast.features import FEATURES, RAW_COLUMNS, to_model_matrix
from src.forecast.metrics import bias, mape, wape


def test_model_matrix_columns_and_category_codes():
    pdf = pd.DataFrame({c: [1.0, 2.0] for c in RAW_COLUMNS if c != "category"})
    pdf["category"] = ["Beverages", "Unknown"]
    X = to_model_matrix(pdf)
    assert list(X.columns) == FEATURES
    assert X["category_code"].tolist() == [2.0, -1.0]


def test_metrics():
    y, yhat = np.array([10, 10, 0]), np.array([8, 12, 1])
    assert wape(y, yhat) == (2 + 2 + 1) / 20
    assert mape(y, yhat) == 0.2
    assert bias(y, yhat) == (1) / 20
```

`tests/test_risk.py`:
```python
import numpy as np
from src.risk.risk import (ceil_to_case_pack, choose_threshold, days_of_cover, precision_recall,
                           stockout_probability, suggested_order_qty)


def test_days_of_cover_basic_and_zero_forecast_is_finite():
    out = days_of_cover([10, 10, 0], [2, 0, 0])
    assert out[0] == 5 and out[1] == 999 and out[2] == 999
    assert np.isfinite(out).all()


def test_stockout_probability_bounds_monotonic_and_zero_sigma():
    p = stockout_probability([0, 5, 10, 50], [10, 10, 10, 10], [3, 3, 3, 3])
    assert (np.diff(p) < 0).all() and p[0] > 0.99 and p[-1] < 0.01
    z = stockout_probability([5, 10, 15], [10, 10, 10], [0, 0, 0])
    assert z.tolist() == [1.0, 0.0, 0.0]
    assert np.isfinite(stockout_probability([0], [0], [0])).all()


def test_ceil_to_case_pack_edges():
    assert ceil_to_case_pack([13, 0, -5, 12, 3], [6, 6, 6, 6, 0]).tolist() == [18, 0, 0, 12, 3]


def test_suggested_order_qty_zero_when_covered_else_case_multiple():
    q = suggested_order_qty(available=[1000, 0], forecast_daily=[5, 5], sigma_daily=[1, 1],
                            lead_time_days=[3, 3], case_pack=[12, 12])
    assert q[0] == 0 and q[1] > 0 and q[1] % 12 == 0
    assert suggested_order_qty([0], [0], [0], [3], [6])[0] == 0


def test_precision_recall_and_threshold_choice():
    assert precision_recall([True, True, False, False], [True, False, True, False]) == (0.5, 0.5)
    assert precision_recall([False, False], [False, False]) == (0.0, 0.0)
    t, p, r = choose_threshold([0.9, 0.8, 0.2, 0.1], [1, 1, 0, 0])
    assert p == 1.0 and r == 1.0 and 0.2 < t <= 0.8
    t2, p2, r2 = choose_threshold([0.6, 0.6, 0.6], [1, 0, 0], min_precision=0.9)
    assert t2 is not None and r2 > 0   # falls back to best F1 when precision target unattainable
```

- [ ] **Step 2: Run to verify they fail**

Run: `uv run pytest tests/test_forecast.py tests/test_risk.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement**

`src/forecast/features.py`:
```python
"""Feature contract shared by training (01) and scoring (02)."""
import pandas as pd

CATEGORY_CODES = {"Fresh": 0, "Dairy": 1, "Beverages": 2, "Dry Goods": 3, "Household": 4}
FEATURES = ["dow", "promo_flag", "lag_7", "lag_14", "lag_21", "lag_28", "mean_7_asof",
            "mean_28_asof", "max_temp_f", "sq_ft", "unit_price", "category_code"]
RAW_COLUMNS = [c for c in FEATURES if c != "category_code"] + ["category"]


def to_model_matrix(pdf: pd.DataFrame) -> pd.DataFrame:
    out = pdf.copy()
    out["category_code"] = out["category"].map(CATEGORY_CODES).fillna(-1)
    return out[FEATURES].astype("float64")
```

`src/forecast/metrics.py`:
```python
import numpy as np


def wape(y, yhat) -> float:
    y, yhat = np.asarray(y, float), np.asarray(yhat, float)
    return float(np.abs(y - yhat).sum() / max(np.abs(y).sum(), 1e-9))


def mape(y, yhat) -> float:
    y, yhat = np.asarray(y, float), np.asarray(yhat, float)
    m = y != 0
    return float(np.mean(np.abs((y[m] - yhat[m]) / y[m]))) if m.any() else float("nan")


def bias(y, yhat) -> float:
    y, yhat = np.asarray(y, float), np.asarray(yhat, float)
    return float((yhat - y).sum() / max(np.abs(y).sum(), 1e-9))
```

`src/risk/risk.py`:
```python
"""Stockout risk and replenishment math. All functions are vectorized and return finite values."""
from __future__ import annotations

import numpy as np
from scipy.stats import norm

EPS = 1e-6
MAX_COVER_DAYS = 999.0


def _f(x) -> np.ndarray:
    return np.nan_to_num(np.asarray(x, dtype=float), nan=0.0, posinf=0.0, neginf=0.0)


def days_of_cover(available, forecast_daily) -> np.ndarray:
    a, f = np.maximum(_f(available), 0), _f(forecast_daily)
    cover = np.where(f > EPS, a / np.maximum(f, EPS), MAX_COVER_DAYS)
    return np.minimum(cover, MAX_COVER_DAYS)


def stockout_probability(available, mean_demand, sigma) -> np.ndarray:
    a, m, s = _f(available), _f(mean_demand), _f(sigma)
    p = norm.sf((a - m) / np.maximum(s, EPS))
    return np.clip(np.where(s > EPS, p, (m > a).astype(float)), 0.0, 1.0)


def safety_stock(sigma_daily, lead_time_days, z: float = 1.65) -> np.ndarray:
    return z * np.maximum(_f(sigma_daily), 0) * np.sqrt(np.maximum(_f(lead_time_days), 0))


def ceil_to_case_pack(qty, case_pack) -> np.ndarray:
    q = np.maximum(_f(qty), 0)
    cp = np.maximum(_f(case_pack), 1)
    return (np.ceil(np.round(q / cp, 9)) * cp).astype(int)


def suggested_order_qty(available, forecast_daily, sigma_daily, lead_time_days, case_pack,
                        review_period_days: int = 7, z: float = 1.65) -> np.ndarray:
    lt = _f(lead_time_days)
    need = (_f(forecast_daily) * (lt + review_period_days)
            + safety_stock(sigma_daily, lt, z) - _f(available))
    return ceil_to_case_pack(need, case_pack)


def precision_recall(pred, labels) -> tuple[float, float]:
    p, y = np.asarray(pred).astype(bool), np.asarray(labels).astype(bool)
    tp, fp, fn = int((p & y).sum()), int((p & ~y).sum()), int((~p & y).sum())
    return (tp / (tp + fp) if tp + fp else 0.0, tp / (tp + fn) if tp + fn else 0.0)


def choose_threshold(scores, labels, min_precision: float = 0.5):
    """Highest-recall threshold meeting min_precision; otherwise the best-F1 threshold."""
    s = _f(scores)
    best, best_f1, best_f1_val = None, None, -1.0
    for t in np.round(np.arange(0.05, 0.96, 0.05), 2):
        prec, rec = precision_recall(s >= t, labels)
        if prec >= min_precision and (best is None or rec > best[2] or (rec == best[2] and prec > best[1])):
            best = (float(t), prec, rec)
        f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
        if f1 > best_f1_val:
            best_f1, best_f1_val = (float(t), prec, rec), f1
    return best or best_f1
```

- [ ] **Step 4: Run to verify they pass**

Run: `uv run pytest tests/test_forecast.py tests/test_risk.py -v`
Expected: 7 passed.

- [ ] **Step 5: Commit**

```bash
git add src/forecast src/risk tests/test_forecast.py tests/test_risk.py
git commit -m "feat: forecast feature contract, metrics, and stockout risk math

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 4: App backend (Lakebase reads/writes, Genie)

**Files:**
- Create: `app/backend.py`
- Test: `tests/test_backend.py`

**Interfaces:**
- Produces in `app.backend`:
  - `VALID_ACTIONS = {"approve", "adjust", "dismiss"}`
  - `build_alerts_query(region=None, store_id=None, category=None) -> tuple[str, list]`
  - `load_alerts(conn, region=None, store_id=None, category=None) -> list[dict]`
  - `validate_action(action, adjusted_qty) -> None` (raises `ValueError`)
  - `record_action(conn, alert_id, action, actor, adjusted_qty=None, note=None) -> int` (returns `action_id`)
  - `kpis(rows: list[dict]) -> dict` with keys `at_risk`, `revenue_at_risk`, `actioned_pct`
  - `connect_lakebase(w, instance_name, dbname, user=None)` returns a psycopg connection with autocommit
  - `ask_genie(w, space_id, question) -> dict` with keys `text`, `sql`, `description`, `columns`, `rows`
- Postgres objects it relies on (created in Task 10): `public.replenishment_alerts_synced` and `app.alert_actions(action_id bigserial, alert_id, action, adjusted_qty, actor, note, acted_at)`.

- [ ] **Step 1: Write failing tests** (`tests/test_backend.py`)

```python
import pytest
from app import backend


class FakeCursor:
    def __init__(self, rows=None, description=None, fetchone=None):
        self.executed, self._rows, self.description, self._one = [], rows or [], description, fetchone
    def execute(self, sql, params=None):
        self.executed.append((sql, params))
    def fetchall(self):
        return self._rows
    def fetchone(self):
        return self._one
    def __enter__(self):
        return self
    def __exit__(self, *a):
        return False


class FakeConn:
    def __init__(self, cursor):
        self.cur = cursor
    def cursor(self):
        return self.cur


def test_filters_are_parameterized_not_interpolated():
    evil = "S001'; DROP TABLE app.alert_actions; --"
    sql, params = backend.build_alerts_query(region="West", store_id=evil)
    assert evil not in sql and params == ["West", evil]
    assert sql.count("%s") == 2


def test_latest_action_wins_ordering():
    sql, _ = backend.build_alerts_query()
    assert "ORDER BY x.acted_at DESC, x.action_id DESC" in sql and "LIMIT 1" in sql


@pytest.mark.parametrize("action,qty", [("delete", None), ("adjust", None), ("adjust", 0), ("adjust", -3)])
def test_invalid_actions_rejected_before_write(action, qty):
    cur = FakeCursor()
    with pytest.raises(ValueError):
        backend.record_action(FakeConn(cur), "A1", action, "mgr", adjusted_qty=qty)
    assert cur.executed == []


def test_record_action_inserts_with_params():
    cur = FakeCursor(fetchone=(42,))
    assert backend.record_action(FakeConn(cur), "A1", "adjust", "mgr", adjusted_qty=24, note="n") == 42
    sql, params = cur.executed[0]
    assert "INSERT INTO app.alert_actions" in sql and params == ("A1", "adjust", 24, "mgr", "n")


def test_load_alerts_maps_rows_and_kpis():
    cur = FakeCursor(rows=[("A1", 100.0, "approve"), ("A2", 50.0, None)],
                     description=[("alert_id",), ("revenue_at_risk",), ("last_action",)])
    rows = backend.load_alerts(FakeConn(cur))
    assert rows[0] == {"alert_id": "A1", "revenue_at_risk": 100.0, "last_action": "approve"}
    k = backend.kpis(rows)
    assert k == {"at_risk": 2, "revenue_at_risk": 150.0, "actioned_pct": 0.5}
    assert backend.kpis([]) == {"at_risk": 0, "revenue_at_risk": 0.0, "actioned_pct": 0.0}
```

- [ ] **Step 2: Run to verify they fail**

Run: `uv run pytest tests/test_backend.py -v`
Expected: FAIL (`AttributeError`/`ModuleNotFoundError`).

- [ ] **Step 3: Implement `app/backend.py`**

```python
"""Data access for the FreshMart replenishment app (Lakebase + Genie). UI-free and testable."""
from __future__ import annotations

import os
import uuid

VALID_ACTIONS = {"approve", "adjust", "dismiss"}

ALERTS_SQL = """
SELECT a.alert_id, a.as_of_date, a.store_id, a.store_name, a.region, a.sku, a.product_name,
       a.category, a.on_hand_eod, a.inbound_within_lt, a.forecast_daily, a.days_of_cover,
       a.lead_time_days, a.case_pack, a.risk_score, a.suggested_order_qty, a.revenue_at_risk,
       a.llm_explanation, l.action AS last_action, l.adjusted_qty AS last_qty, l.acted_at
FROM public.replenishment_alerts_synced a
LEFT JOIN LATERAL (
    SELECT x.action, x.adjusted_qty, x.acted_at FROM app.alert_actions x
    WHERE x.alert_id = a.alert_id
    ORDER BY x.acted_at DESC, x.action_id DESC LIMIT 1
) l ON true
"""


def build_alerts_query(region=None, store_id=None, category=None) -> tuple[str, list]:
    clauses, params = [], []
    for col, val in (("a.region", region), ("a.store_id", store_id), ("a.category", category)):
        if val:
            clauses.append(f"{col} = %s")
            params.append(val)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    return ALERTS_SQL + where + " ORDER BY a.revenue_at_risk DESC", params


def load_alerts(conn, region=None, store_id=None, category=None) -> list[dict]:
    sql, params = build_alerts_query(region, store_id, category)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def validate_action(action, adjusted_qty) -> None:
    if action not in VALID_ACTIONS:
        raise ValueError(f"action must be one of {sorted(VALID_ACTIONS)}")
    if action == "adjust" and (adjusted_qty is None or int(adjusted_qty) <= 0):
        raise ValueError("adjust requires a positive adjusted_qty")


def record_action(conn, alert_id, action, actor, adjusted_qty=None, note=None) -> int:
    validate_action(action, adjusted_qty)
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO app.alert_actions (alert_id, action, adjusted_qty, actor, note) "
            "VALUES (%s, %s, %s, %s, %s) RETURNING action_id",
            (alert_id, action, int(adjusted_qty) if adjusted_qty is not None else None, actor, note),
        )
        return int(cur.fetchone()[0])


def kpis(rows: list[dict]) -> dict:
    n = len(rows)
    return {
        "at_risk": n,
        "revenue_at_risk": float(sum(float(r.get("revenue_at_risk") or 0) for r in rows)),
        "actioned_pct": (sum(1 for r in rows if r.get("last_action")) / n) if n else 0.0,
    }


def connect_lakebase(w, instance_name: str, dbname: str, user: str | None = None):
    import psycopg

    inst = w.database.get_database_instance(instance_name)
    cred = w.database.generate_database_credential(request_id=str(uuid.uuid4()), instance_names=[instance_name])
    user = user or os.environ.get("PGUSER") or w.current_user.me().user_name
    return psycopg.connect(host=inst.read_write_dns, dbname=dbname, user=user, password=cred.token,
                           sslmode="require", autocommit=True)


def ask_genie(w, space_id: str, question: str) -> dict:
    msg = w.genie.start_conversation_and_wait(space_id, question)
    out = {"text": None, "sql": None, "description": None, "columns": [], "rows": []}
    for att in msg.attachments or []:
        if getattr(att, "text", None) and att.text.content:
            out["text"] = att.text.content
        if getattr(att, "query", None):
            out["sql"], out["description"] = att.query.query, att.query.description
            res = w.genie.get_message_attachment_query_result(space_id, msg.conversation_id, msg.id,
                                                              att.attachment_id)
            sr = res.statement_response
            if sr and sr.manifest and sr.manifest.schema:
                out["columns"] = [c.name for c in sr.manifest.schema.columns]
            if sr and sr.result and sr.result.data_array:
                out["rows"] = sr.result.data_array
    return out
```

- [ ] **Step 4: Run to verify they pass**

Run: `uv run pytest tests/test_backend.py -v`
Expected: 8 passed.

- [ ] **Step 5: Commit**

```bash
git add app/backend.py tests/test_backend.py
git commit -m "feat: app backend for Lakebase alerts, actions, and Genie

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 5: Workspace, Unity Catalog setup, and raw data landing

**Files:**
- Create: `scripts/sqlrun.py`, `scripts/sql/setup_uc.sql`, `.env` (ignored)
- Test: `tests/test_sqlrun.py`
- Evidence: `evidence/data_generation.log`, `evidence/uc_setup.md`

**Interfaces:**
- Produces in `scripts.sqlrun`: `split_statements(sql) -> list[str]` (respects `$$` blocks); `run_sql(w, warehouse_id, statement) -> tuple[list[str], list[list]]`; `to_markdown(cols, rows, max_rows=50) -> str`. CLI: `python scripts/sqlrun.py <file.sql> [--out evidence/x.md]`, reading `DATABRICKS_WAREHOUSE_ID`.

- [ ] **Step 1: Provision the workspace**

Invoke skill `fe-databricks-tools:databricks-fe-vm-workspace-deployment` to create (or reuse) a **serverless AWS** FEVM workspace with Lakebase, Apps, Genie, and Foundation Model APIs available. Note the CLI profile it configures. Then:
```bash
databricks auth describe --profile <profile>     # confirm login works
databricks warehouses list --profile <profile> -o json | python3 -c "import json,sys;[print(w['id'],w['name'],w.get('enable_serverless_compute')) for w in json.load(sys.stdin)]"
databricks serving-endpoints list --profile <profile> -o json | python3 -c "import json,sys;[print(e['name']) for e in json.load(sys.stdin) if e['name'].startswith('databricks-')]"
```
Choose a serverless warehouse and an LLM endpoint, preferring `databricks-claude-sonnet-*`, then `databricks-meta-llama-3-3-70b-instruct`. Write `.env`:
```bash
cat > .env <<'EOF'
DATABRICKS_CONFIG_PROFILE=<profile>
DATABRICKS_WAREHOUSE_ID=<warehouse-id>
LLM_ENDPOINT=<endpoint-name>
EOF
```

- [ ] **Step 2: Write failing test** (`tests/test_sqlrun.py`)

```python
from scripts.sqlrun import split_statements, to_markdown


def test_split_respects_dollar_blocks_and_comments():
    sql = "-- c\nCREATE SCHEMA a;\nCREATE VIEW v WITH METRICS LANGUAGE YAML AS $$\nx: 1;\ny: 2\n$$;\nSELECT 1;\n"
    stmts = split_statements(sql)
    assert len(stmts) == 3
    assert stmts[1].startswith("CREATE VIEW") and "y: 2" in stmts[1]


def test_to_markdown():
    md = to_markdown(["a", "b"], [[1, None]])
    assert md.splitlines()[0] == "| a | b |" and "| 1 |  |" in md
```

- [ ] **Step 3: Run to verify failure**, then implement `scripts/sqlrun.py`

Run: `uv run pytest tests/test_sqlrun.py -v` → FAIL.

```python
"""Run SQL files/statements on a Databricks SQL warehouse and render results as Markdown."""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path


def split_statements(sql: str) -> list[str]:
    stmts, buf, in_dollar = [], [], False
    for line in sql.splitlines():
        if not in_dollar and line.strip().startswith("--"):
            continue
        if line.count("$$") % 2 == 1:
            in_dollar = not in_dollar
        buf.append(line)
        if not in_dollar and line.rstrip().endswith(";"):
            stmt = "\n".join(buf).strip().rstrip(";").strip()
            if stmt:
                stmts.append(stmt)
            buf = []
    tail = "\n".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def run_sql(w, warehouse_id: str, statement: str):
    from databricks.sdk.service.sql import StatementState

    resp = w.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse_id,
                                                   wait_timeout="50s")
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"{resp.status.state}: {resp.status.error.message if resp.status.error else ''}")
    cols = [c.name for c in resp.manifest.schema.columns] if resp.manifest and resp.manifest.schema else []
    rows = resp.result.data_array if resp.result and resp.result.data_array else []
    return cols, rows


def to_markdown(cols, rows, max_rows: int = 50) -> str:
    if not cols:
        return "_(no result set)_"
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in rows[:max_rows]:
        lines.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    if len(rows) > max_rows:
        lines.append(f"\n_{len(rows) - max_rows} more rows not shown_")
    return "\n".join(lines)


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--out")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    parts = [f"# SQL run: `{a.file}`\n"]
    for stmt in split_statements(Path(a.file).read_text()):
        cols, rows = run_sql(w, wh, stmt)
        parts.append(f"```sql\n{stmt}\n```\n\n{to_markdown(cols, rows)}\n")
        print(parts[-1])
    if a.out:
        Path(a.out).write_text("\n".join(parts))
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

Run: `uv run pytest tests/test_sqlrun.py -v` → 2 passed.

- [ ] **Step 4: Write and run `scripts/sql/setup_uc.sql`**

```sql
CREATE CATALOG IF NOT EXISTS freshmart COMMENT 'FreshMart stockout prevention prototype (synthetic data only)';
CREATE SCHEMA IF NOT EXISTS freshmart.raw COMMENT 'Landing volume for raw file drops';
CREATE SCHEMA IF NOT EXISTS freshmart.bronze COMMENT 'Raw ingested records (Auto Loader)';
CREATE SCHEMA IF NOT EXISTS freshmart.silver COMMENT 'Cleaned, typed, deduplicated records';
CREATE SCHEMA IF NOT EXISTS freshmart.gold COMMENT 'Business-ready facts, KPIs, risk and alerts';
CREATE SCHEMA IF NOT EXISTS freshmart.ml COMMENT 'Features, forecasts, backtests, models';
CREATE SCHEMA IF NOT EXISTS freshmart.ops COMMENT 'Operational sync metadata (Lakebase pipelines)';
CREATE SCHEMA IF NOT EXISTS freshmart.gov COMMENT 'Governance functions (masks, row filters)';
CREATE VOLUME IF NOT EXISTS freshmart.raw.landing COMMENT 'Daily raw drops from POS, inventory, supplier, and weather systems';
SHOW SCHEMAS IN freshmart;
```
Run: `set -a; source .env; set +a; uv run python scripts/sqlrun.py scripts/sql/setup_uc.sql --out evidence/uc_setup.md`
Expected: final `SHOW SCHEMAS` lists all 7 schemas plus `information_schema`/`default`. If `CREATE CATALOG` fails for lack of a storage location, rerun the statement with `MANAGED LOCATION` set to the workspace's default storage, as shown by `databricks catalogs list`.

- [ ] **Step 5: Generate and upload data**

```bash
uv run python -m src.data_gen.generate --out data 2>&1 | tee evidence/data_generation.log
databricks fs cp -r data/landing dbfs:/Volumes/freshmart/raw/landing --overwrite
databricks fs ls dbfs:/Volumes/freshmart/raw/landing/pos_sales | wc -l      # expect 180
databricks fs ls dbfs:/Volumes/freshmart/raw/landing/inventory | wc -l      # expect 181
```
Expected log: about 4.5M pos/inventory rows, dirty counts about 2,250 each, and a stockout rate of roughly 4–10%. If the rate is outside that band, adjust `order_up_to_extra_days`, rerun, and re-upload (`--overwrite`).

- [ ] **Step 6: Commit**

```bash
git add scripts/sqlrun.py scripts/sql/setup_uc.sql scripts/__init__.py tests/test_sqlrun.py evidence/data_generation.log evidence/uc_setup.md
git commit -m "feat: UC catalog setup, SQL runner, and raw data landing evidence

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 6: Lakeflow Declarative Pipeline + bundle + pipeline evidence

**Files:**
- Create: `databricks.yml`, `resources/pipeline.yml`, `resources/lakebase.yml`, `src/pipeline/bronze.py`, `src/pipeline/silver.py`, `src/pipeline/gold.py`, `scripts/dump_evidence.py`
- Evidence: `evidence/pipeline_run.log`, `evidence/pipeline_events.md`, `evidence/dq_expectations.md`

**Interfaces:**
- Produces tables:
  - Bronze `freshmart.bronze.{pos_sales,inventory,shipments,promotions,weather,stores,products}`, each with `_ingest_file`, `_ingest_ts`.
  - Silver `freshmart.silver.*`, same names and typed columns per the Task 2 contracts.
  - `freshmart.gold.daily_store_sku` columns: `sale_date, store_id, store_name, region, sku, product_name, category, units_sold, unit_price, promo_flag, revenue, on_hand_eod, on_order, stockout_flag, lead_time_days, case_pack, unit_cost, expected_demand, est_lost_units, est_lost_sales`.
  - `freshmart.gold.stockout_events`: rows of `daily_store_sku` where `stockout_flag`.
  - `freshmart.gold.kpi_daily` columns: `sale_date, store_id, store_name, region, store_sku_days, stockout_days, osa, units_sold, revenue, est_lost_sales`.
  - `freshmart.gold.dim_products`.
- Produces `scripts/dump_evidence.py` subcommands: `pipeline --pipeline-id`, `tables`, `lineage`, `mlflow`. Each writes Markdown into `evidence/`.

- [ ] **Step 1: Bundle config**

`databricks.yml`:
```yaml
bundle:
  name: freshmart-stockout

include:
  - resources/*.yml

sync:
  exclude:
    - data/**
    - .venv/**
    - .state/**
    - deck/**

variables:
  catalog:
    default: freshmart
  warehouse_id:
    description: Serverless SQL warehouse id
  llm_endpoint:
    description: Foundation Model serving endpoint used by ai_query
  genie_space_id:
    description: Genie space id (set after Task 11)
    default: ""

targets:
  dev:
    default: true
```

`resources/pipeline.yml`:
```yaml
resources:
  pipelines:
    freshmart_ingest:
      name: freshmart-ingest
      catalog: ${var.catalog}
      schema: bronze
      serverless: true
      continuous: false
      channel: CURRENT
      libraries:
        - file: {path: ../src/pipeline/bronze.py}
        - file: {path: ../src/pipeline/silver.py}
        - file: {path: ../src/pipeline/gold.py}
      configuration:
        freshmart.catalog: ${var.catalog}
        freshmart.landing_path: /Volumes/${var.catalog}/raw/landing
```

`resources/lakebase.yml`:
```yaml
resources:
  database_instances:
    freshmart_lb:
      name: freshmart-lb
      capacity: CU_1
```

- [ ] **Step 2: Pipeline code**

`src/pipeline/bronze.py`:
```python
"""Bronze: Auto Loader ingestion of raw daily file drops from the landing volume."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("freshmart.catalog", "freshmart")  # noqa: F821
LANDING = spark.conf.get("freshmart.landing_path")  # noqa: F821

FEEDS = {"pos_sales": "csv", "inventory": "json", "shipments": "csv", "promotions": "csv",
         "weather": "csv", "stores": "csv", "products": "csv"}


def _autoload(feed: str, fmt: str):
    reader = (spark.readStream.format("cloudFiles")  # noqa: F821
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.inferColumnTypes", "true"))
    if fmt == "csv":
        reader = reader.option("header", "true")
    return reader.load(f"{LANDING}/{feed}").select(
        "*", F.col("_metadata.file_path").alias("_ingest_file"), F.current_timestamp().alias("_ingest_ts"))


def _register(feed: str, fmt: str):
    @dp.table(name=f"{CATALOG}.bronze.{feed}",
              comment=f"Raw {feed} records ingested incrementally by Auto Loader from {LANDING}/{feed}")
    def _bronze():
        return _autoload(feed, fmt)


for _feed, _fmt in FEEDS.items():
    _register(_feed, _fmt)
```

`src/pipeline/silver.py`:
```python
"""Silver: typed, deduplicated, quality-checked records."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("freshmart.catalog", "freshmart")  # noqa: F821
B = f"{CATALOG}.bronze"
S = f"{CATALOG}.silver"


def _read(name):
    return spark.read.table(f"{B}.{name}")  # noqa: F821


@dp.materialized_view(name=f"{S}.stores", comment="Store master: region, size, manager contact")
@dp.expect_or_drop("store_id_present", "store_id IS NOT NULL")
def stores():
    return _read("stores").select("store_id", "store_name", "region", F.col("sq_ft").cast("int"),
                                  "store_manager_email").dropDuplicates(["store_id"])


@dp.materialized_view(name=f"{S}.products", comment="Product master: category, case pack, cost, price, supplier lead time")
@dp.expect_or_drop("sku_present", "sku IS NOT NULL")
def products():
    return _read("products").select(
        "sku", "product_name", "category", F.col("case_pack").cast("int"), F.col("unit_cost").cast("double"),
        F.col("unit_price").cast("double"), F.col("lead_time_days").cast("int")).dropDuplicates(["sku"])


@dp.materialized_view(name=f"{S}.pos_sales", comment="Daily POS sales per store and SKU; invalid rows dropped by expectations")
@dp.expect_or_drop("sku_not_null", "sku IS NOT NULL")
@dp.expect_or_drop("non_negative_units", "units_sold >= 0")
@dp.expect_or_drop("known_store", "store_known")
@dp.expect("plausible_price", "unit_price BETWEEN 0.05 AND 100")
def pos_sales():
    known = spark.read.table(f"{S}.stores").select("store_id").withColumn("store_known", F.lit(True))  # noqa: F821
    return (_read("pos_sales")
            .select(F.to_date("sale_date").alias("sale_date"), "store_id", "sku",
                    F.col("units_sold").cast("int"), F.col("unit_price").cast("double"),
                    F.col("promo_flag").cast("int"))
            .join(known, "store_id", "left")
            .withColumn("store_known", F.coalesce("store_known", F.lit(False))))


@dp.materialized_view(name=f"{S}.inventory", comment="End-of-day on-hand and on-order per store and SKU; resent files deduplicated")
@dp.expect_or_drop("non_negative_on_hand", "on_hand_eod >= 0")
def inventory():
    return (_read("inventory")
            .select(F.to_date("snapshot_date").alias("snapshot_date"), "store_id", "sku",
                    F.col("on_hand_eod").cast("int"), F.col("on_order").cast("int"))
            .dropDuplicates(["snapshot_date", "store_id", "sku"]))


@dp.materialized_view(name=f"{S}.shipments", comment="Supplier purchase-order lines with promised vs actual delivery")
@dp.expect_or_drop("positive_qty", "qty > 0")
def shipments():
    return _read("shipments").select(
        "po_id", "store_id", "sku", F.to_date("order_date").alias("order_date"),
        F.to_date("promised_date").alias("promised_date"), F.to_date("actual_date").alias("actual_date"),
        F.col("qty").cast("int")).dropDuplicates(["po_id"])


@dp.materialized_view(name=f"{S}.promotions", comment="Promotion calendar by SKU and region")
def promotions():
    return _read("promotions").select(
        "promo_id", "sku", "region", F.to_date("start_date").alias("start_date"),
        F.to_date("end_date").alias("end_date"), F.col("discount_pct").cast("double"))


@dp.materialized_view(name=f"{S}.weather", comment="Daily max temperature by region, including a 7-day forecast")
def weather():
    return _read("weather").select(F.to_date("weather_date").alias("weather_date"), "region",
                                   F.col("max_temp_f").cast("double"))
```

`src/pipeline/gold.py`:
```python
"""Gold: store-SKU-day fact with stockout flags and estimated lost sales, KPIs, and dimensions."""
from pyspark import pipelines as dp

CATALOG = spark.conf.get("freshmart.catalog", "freshmart")  # noqa: F821
S, G = f"{CATALOG}.silver", f"{CATALOG}.gold"


@dp.materialized_view(name=f"{G}.dim_products", comment="Product dimension for analytics and Genie")
def dim_products():
    return spark.read.table(f"{S}.products")  # noqa: F821


@dp.materialized_view(
    name=f"{G}.daily_store_sku",
    comment=("One row per store, SKU and day. stockout_flag = end-of-day on hand is zero. expected_demand = "
             "trailing average of the same weekday over the last 4 in-stock weeks; est_lost_sales = unmet "
             "expected demand x price on stockout days."))
def daily_store_sku():
    return spark.sql(f"""  -- noqa
    WITH j AS (
      SELECT p.sale_date, p.store_id, s.store_name, s.region, p.sku, pr.product_name, pr.category,
             p.units_sold, p.unit_price, p.promo_flag, p.units_sold * p.unit_price AS revenue,
             i.on_hand_eod, i.on_order, (i.on_hand_eod = 0) AS stockout_flag,
             pr.lead_time_days, pr.case_pack, pr.unit_cost
      FROM {S}.pos_sales p
      JOIN {S}.inventory i ON i.snapshot_date = p.sale_date AND i.store_id = p.store_id AND i.sku = p.sku
      JOIN {S}.stores s ON s.store_id = p.store_id
      JOIN {S}.products pr ON pr.sku = p.sku),
    e AS (
      SELECT *, avg(CASE WHEN NOT stockout_flag THEN units_sold END) OVER (
               PARTITION BY store_id, sku, dayofweek(sale_date) ORDER BY sale_date
               ROWS BETWEEN 4 PRECEDING AND 1 PRECEDING) AS expected_demand
      FROM j)
    SELECT *,
      CASE WHEN stockout_flag THEN greatest(coalesce(expected_demand, 0) - units_sold, 0) ELSE 0 END AS est_lost_units,
      CASE WHEN stockout_flag THEN greatest(coalesce(expected_demand, 0) - units_sold, 0) * unit_price ELSE 0 END AS est_lost_sales
    FROM e
    """)


@dp.materialized_view(name=f"{G}.stockout_events", comment="Store-SKU-days that ended with zero on hand")
def stockout_events():
    return spark.read.table(f"{G}.daily_store_sku").where("stockout_flag")  # noqa: F821


@dp.materialized_view(name=f"{G}.kpi_daily",
                      comment="Daily store KPIs: on-shelf availability (osa = 1 - stockout_days/store_sku_days), revenue, estimated lost sales")
def kpi_daily():
    return spark.sql(f"""
    SELECT sale_date, store_id, store_name, region,
           count(*) AS store_sku_days,
           sum(CAST(stockout_flag AS INT)) AS stockout_days,
           1 - avg(CAST(stockout_flag AS DOUBLE)) AS osa,
           sum(units_sold) AS units_sold, sum(revenue) AS revenue, sum(est_lost_sales) AS est_lost_sales
    FROM {G}.daily_store_sku GROUP BY ALL
    """)
```

- [ ] **Step 3: Deploy and run**

```bash
set -a; source .env; set +a
databricks bundle validate --var warehouse_id=$DATABRICKS_WAREHOUSE_ID --var llm_endpoint=$LLM_ENDPOINT
databricks bundle deploy   --var warehouse_id=$DATABRICKS_WAREHOUSE_ID --var llm_endpoint=$LLM_ENDPOINT
databricks bundle run freshmart_ingest 2>&1 | tee evidence/pipeline_run.log
```
Expected: the update completes and all 7 bronze, 7 silver, and 4 gold datasets are created. The deploy also creates the Lakebase instance `freshmart-lb`, which can take several minutes. If the `database_instances` resource is rejected by this CLI version, remove `resources/lakebase.yml` and create the instance with `databricks database create-database-instance freshmart-lb --capacity CU_1`, or follow the `fe-databricks-tools:databricks-lakebase` skill. Note the fallback in the README.

- [ ] **Step 4: Write `scripts/dump_evidence.py`**

```python
"""Dump run evidence (pipeline events, DQ, table counts, lineage, MLflow) as Markdown."""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.sqlrun import run_sql, to_markdown  # noqa: E402

EVID = Path("evidence")
C = os.environ.get("CATALOG", "freshmart")
TABLES = [f"{C}.{t}" for t in [
    "bronze.pos_sales", "bronze.inventory", "bronze.shipments", "bronze.weather",
    "silver.pos_sales", "silver.inventory", "silver.shipments", "silver.promotions", "silver.weather",
    "silver.stores", "silver.products", "gold.daily_store_sku", "gold.stockout_events", "gold.kpi_daily",
    "ml.features_daily", "ml.forecast_daily", "ml.risk_inputs", "gold.stockout_risk",
    "gold.replenishment_alerts", "gold.store_directory"]]


def section(w, wh, title, sql):
    try:
        cols, rows = run_sql(w, wh, sql)
        body = to_markdown(cols, rows, max_rows=100)
    except Exception as e:  # record failures as evidence rather than hiding them
        body = f"**Query failed:** `{e}`"
    return f"## {title}\n\n```sql\n{sql.strip()}\n```\n\n{body}\n"


def pipeline(w, wh, pipeline_id):
    flows = section(w, wh, "Completed flows and output rows", f"""
SELECT timestamp, origin.flow_name AS flow, details:flow_progress.status AS status,
       details:flow_progress.metrics.num_output_rows AS output_rows
FROM event_log('{pipeline_id}')
WHERE event_type = 'flow_progress' AND details:flow_progress.status = 'COMPLETED'
ORDER BY timestamp""")
    updates = section(w, wh, "Pipeline updates", f"""
SELECT timestamp, details:update_progress.state AS state
FROM event_log('{pipeline_id}') WHERE event_type = 'update_progress' ORDER BY timestamp""")
    (EVID / "pipeline_events.md").write_text(f"# Lakeflow pipeline event log\n\n{updates}\n{flows}")
    dq = section(w, wh, "Expectation results", f"""
SELECT flow, e.name AS expectation, sum(e.passed_records) AS passed, sum(e.failed_records) AS failed
FROM (
  SELECT origin.flow_name AS flow,
         explode(from_json(details:flow_progress.data_quality.expectations,
           'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('{pipeline_id}') WHERE event_type = 'flow_progress')
GROUP BY ALL ORDER BY flow, expectation""")
    dedupe = section(w, wh, "Bronze vs silver row counts (drops + dedupe)", f"""
SELECT 'pos_sales' AS feed, (SELECT count(*) FROM {C}.bronze.pos_sales) AS bronze_rows,
       (SELECT count(*) FROM {C}.silver.pos_sales) AS silver_rows
UNION ALL
SELECT 'inventory', (SELECT count(*) FROM {C}.bronze.inventory), (SELECT count(*) FROM {C}.silver.inventory)""")
    (EVID / "dq_expectations.md").write_text(f"# Data quality evidence\n\n{dq}\n{dedupe}")


def tables(w, wh):
    sql = "\nUNION ALL\n".join(f"SELECT '{t}' AS table_name, count(*) AS row_count FROM {t}" for t in TABLES)
    (EVID / "table_row_counts.md").write_text("# Table row counts\n\n" + section(w, wh, "Row counts", sql))


def lineage(w, wh):
    (EVID / "uc_lineage.md").write_text("# Unity Catalog lineage (system.access.table_lineage)\n\n" + section(
        w, wh, "Table-level lineage edges", f"""
SELECT source_table_full_name, target_table_full_name, entity_type, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE (source_table_catalog = '{C}' OR target_table_catalog = '{C}')
  AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name"""))


def mlflow_dump(_w, _wh):
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_registry_uri("databricks-uc")
    c = MlflowClient()
    name = f"{C}.ml.demand_forecast"
    lines = [f"# MLflow / UC model evidence\n\nModel: `{name}`\n", "| version | run_id | aliases | status |",
             "|---|---|---|---|"]
    for v in c.search_model_versions(f"name='{name}'"):
        mv = c.get_model_version(name, v.version)
        lines.append(f"| {v.version} | {v.run_id} | {','.join(mv.aliases or [])} | {v.status} |")
        run = c.get_run(v.run_id)
        lines.append(f"\nRun `{v.run_id}` metrics: `{run.data.metrics}`\n\nparams: `{run.data.params}`\n")
    (EVID / "mlflow_run.md").write_text("\n".join(lines))


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["pipeline", "tables", "lineage", "mlflow"])
    ap.add_argument("--pipeline-id")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    EVID.mkdir(exist_ok=True)
    {"pipeline": lambda: pipeline(w, wh, a.pipeline_id), "tables": lambda: tables(w, wh),
     "lineage": lambda: lineage(w, wh), "mlflow": lambda: mlflow_dump(w, wh)}[a.what]()
    print(f"wrote evidence for {a.what}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 5: Dump and verify pipeline evidence**

```bash
PIPELINE_ID=$(databricks bundle summary -o json | python3 -c "import json,sys;print(json.load(sys.stdin)['resources']['pipelines']['freshmart_ingest']['id'])")
uv run python scripts/dump_evidence.py pipeline --pipeline-id $PIPELINE_ID
grep -E "sku_not_null|non_negative_units|known_store" evidence/dq_expectations.md
```
Expected: `failed` counts for `sku_not_null`, `non_negative_units`, and `known_store` match the dirty counts in `evidence/data_generation.log`. Silver inventory has 25,000 fewer rows than bronze, which is the resent file deduplicated.

- [ ] **Step 6: Commit**

```bash
git add databricks.yml resources/pipeline.yml resources/lakebase.yml src/pipeline scripts/dump_evidence.py evidence/pipeline_run.log evidence/pipeline_events.md evidence/dq_expectations.md
git commit -m "feat: Lakeflow declarative pipeline (bronze/silver/gold) with DQ evidence

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 7: Notebook 01 — train demand forecast (MLflow + UC registry)

**Files:**
- Create: `src/nb_bootstrap.py`, `notebooks/src/01_train_forecast.py` (jupytext percent), `scripts/run_notebooks.sh`
- Output: `notebooks/01_train_forecast.ipynb` (executed, committed with outputs), `evidence/forecast_metrics.json`, `evidence/notebook_runs.log`

**Interfaces:**
- Consumes: `freshmart.gold.daily_store_sku`, `silver.{promotions,stores,products,weather}`; `src.forecast.features`, `src.forecast.metrics`.
- Produces:
  - `freshmart.ml.features_daily` covering every store × SKU from the first date to last date + 7. Columns: `store_id, sku, sale_date, units_sold, stockout_flag, promo_flag, dow, lag_7, lag_14, lag_21, lag_28, mean_7_asof, mean_28_asof, max_temp_f, sq_ft, region, category, unit_price, lead_time_days, case_pack`.
  - `freshmart.ml.forecast_residual_scale(category, k)`.
  - UC model `freshmart.ml.demand_forecast@champion`.
  - `evidence/forecast_metrics.json` with keys `wape_model, wape_baseline, mape_model, mape_baseline, bias_model, wape_improvement_pct, train_rows, test_rows, cutoff_date, max_date, run_id, model_version`.
- Produces `src.nb_bootstrap.bootstrap(g: dict) -> None`. When running inside Databricks it installs packages; when running locally it creates a serverless `DatabricksSession`. It injects `spark`, `IN_DATABRICKS`, `REPO_ROOT`, `LOCAL_EVIDENCE` (a local path, or `None` in Databricks), `param(name, default)` (widget, then env var, then default), and `CATALOG` into `g`. Every notebook's first code cell is exactly:
  ```python
  import os, sys
  sys.path.insert(0, os.path.abspath(".."))
  from src.nb_bootstrap import bootstrap
  bootstrap(globals())
  ```

- [ ] **Step 0: Write `src/nb_bootstrap.py`**

```python
"""Shared first cell for notebooks that run both locally (Databricks Connect) and as job tasks."""
import os
import subprocess
import sys

PIP = ["lightgbm>=4.5", "mlflow[databricks]>=3.1", "scipy", "psycopg[binary]>=3.2", "tabulate"]


def bootstrap(g: dict) -> None:
    in_db = "DATABRICKS_RUNTIME_VERSION" in os.environ
    if in_db:
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", *PIP])
    else:
        from databricks.connect import DatabricksSession
        g["spark"] = DatabricksSession.builder.serverless().getOrCreate()
    dbutils = g.get("dbutils")

    def param(name, default):
        try:
            return dbutils.widgets.get(name)
        except Exception:
            return os.environ.get(name.upper(), default)

    repo_root = os.path.abspath("..")
    g.update(IN_DATABRICKS=in_db, REPO_ROOT=repo_root, param=param, CATALOG=param("catalog", "freshmart"),
             LOCAL_EVIDENCE=None if in_db else os.path.join(repo_root, "evidence"))
    print("running in", "Databricks" if in_db else "local Databricks Connect (serverless)", "| catalog:", g["CATALOG"])
```

- [ ] **Step 1: Write `scripts/run_notebooks.sh`**

```bash
#!/usr/bin/env bash
# Convert jupytext sources to .ipynb and execute them locally via Databricks Connect (serverless),
# keeping every cell output in the committed notebook.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
for nb in "$@"; do
  src="notebooks/src/${nb}.py"; out="notebooks/${nb}.ipynb"
  uv run jupytext --to ipynb --set-kernel python3 "$src" -o "$out"
  echo "=== $(date -u +%FT%TZ) executing $out" | tee -a evidence/notebook_runs.log
  uv run jupyter nbconvert --to notebook --execute --inplace \
    --ExecutePreprocessor.timeout=5400 "$out" 2>&1 | tee -a evidence/notebook_runs.log
  echo "=== $(date -u +%FT%TZ) finished $out" | tee -a evidence/notebook_runs.log
done
```
Run: `chmod +x scripts/run_notebooks.sh`

- [ ] **Step 2: Write `notebooks/src/01_train_forecast.py`**

```python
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
params = dict(objective="poisson", n_estimators=600, learning_rate=0.05, num_leaves=63, min_child_samples=50,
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
# σ_daily = k_category × √forecast, where k = std(residual / √max(pred, 0.25)) on the backtest window.

# %%
scale = (test.assign(r=(test.units_sold - pred) / np.sqrt(np.maximum(pred, 0.25)))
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
```

- [ ] **Step 3: Execute locally**

Run: `scripts/run_notebooks.sh 01_train_forecast`
Expected: the notebook finishes. The printed summary shows `wape_model < wape_baseline` (`wape_improvement_pct > 0`), and the model version is registered with alias `champion`. If `toPandas()` runs out of memory or exceeds 10 minutes, add `AND rand(42) < 0.5` to the training `WHERE` clause and rerun. If Databricks Connect reports a serverless version mismatch, reinstall the version it names (`uv add "databricks-connect==<x.y>.*"`).

- [ ] **Step 4: Commit**

```bash
git add src/nb_bootstrap.py notebooks/src/01_train_forecast.py notebooks/01_train_forecast.ipynb scripts/run_notebooks.sh evidence/forecast_metrics.json evidence/notebook_runs.log
git commit -m "feat: train and register LightGBM demand forecast (executed notebook)

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 8: Notebook 02 — score stockout risk, backtest alerts, explain with GenAI

**Files:**
- Create: `notebooks/src/02_score_and_explain.py`
- Output: `notebooks/02_score_and_explain.ipynb`, `evidence/impact_summary.json`, `evidence/alert_samples.md`

**Interfaces:**
- Consumes: `ml.features_daily`, `ml.forecast_residual_scale`, `freshmart.ml.demand_forecast@champion`, `gold.daily_store_sku`, `silver.shipments`; `src.risk.risk`; `LLM_ENDPOINT`.
- Produces:
  - `freshmart.ml.forecast_daily(store_id, sku, sale_date, forecast_units)`
  - `freshmart.ml.risk_inputs`, with one row per as-of date in the last 28 days plus today: as-of date × store-SKU
  - `freshmart.ml.alert_backtest`
  - `freshmart.gold.stockout_risk`, today's store-SKU risk. Columns: `as_of_date, store_id, store_name, region, sku, product_name, category, on_hand_eod, inbound_within_lt, forecast_daily, avg_sales_last_7, days_of_cover, lead_time_days, case_pack, unit_price, risk_score, suggested_order_qty, revenue_at_risk, at_risk`.
  - `freshmart.gold.replenishment_alerts`: the stockout_risk columns plus `alert_id (NOT NULL), promo_next_7, max_temp_next_7, late_shipments, status, created_at, llm_explanation`.
  - `evidence/impact_summary.json` keys used by the deck: `stores, skus, days_of_history, osa_baseline_pct, stockout_rate_pct, baseline_lost_sales_usd, annual_lost_sales_usd, lost_sales_estimate_vs_truth_pct, alert_threshold, alert_precision_pct, alert_recall_pct, rule_precision_pct, rule_recall_pct, lost_sales_caught_pct, rule_lost_sales_caught_pct, action_rate_assumption_pct, recoverable_annual_usd, osa_projected_pct, alerts_today, revenue_at_risk_today_usd, west_beverage_alerts_today`.

- [ ] **Step 1: Write `notebooks/src/02_score_and_explain.py`**

Start with a markdown title cell `# 02 · Score stockout risk, backtest alerts, explain with GenAI` and the standard first code cell (`import os, sys` / `sys.path.insert(0, os.path.abspath(".."))` / `from src.nb_bootstrap import bootstrap` / `bootstrap(globals())`). Then:

```python
# %%
import datetime as dt, json
import numpy as np, pandas as pd, mlflow
from src.forecast.features import RAW_COLUMNS, to_model_matrix
from src.risk.risk import (choose_threshold, days_of_cover, precision_recall, stockout_probability,
                           suggested_order_qty)
C = CATALOG
LLM_ENDPOINT = param("llm_endpoint", "databricks-claude-sonnet-4-5")
BACKTEST_DAYS, TOP_N_ALERTS, ACTION_RATE = 28, 200, 0.70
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
ri["rule_flag"] = ri.available < ri.avg_sales_last_7 * lt   # today's manual heuristic: cover < lead time
assert np.isfinite(ri[["days_of_cover", "risk_score", "revenue_at_risk"]].to_numpy()).all()
print(f"{len(ri):,} risk rows")

# %% [markdown]
# ## Backtest: would the alerts have warned a full lead time ahead?

# %%
bt = ri[(ri.as_of_date < max_date) & (ri.days_observed == ri.lead_time_days) & (ri.on_hand_eod > 0)].copy()
thr, prec, rec = choose_threshold(bt.risk_score, bt.actual_stockout_within_lt.fillna(0))
rule_prec, rule_rec = precision_recall(bt.rule_flag, bt.actual_stockout_within_lt.fillna(0))
print(f"model alerts: threshold={thr} precision={prec:.1%} recall={rec:.1%} | "
      f"manual rule: precision={rule_prec:.1%} recall={rule_rec:.1%}")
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
ep = episodes[(episodes.as_of_date >= start) & (episodes.start_date <= max_date)].copy()
ep = ep.merge(ri[["as_of_date", "store_id", "sku", "risk_score", "rule_flag", "on_hand_eod"]],
              on=["as_of_date", "store_id", "sku"], how="inner")
ep = ep[ep.on_hand_eod > 0]
caught = (ep.risk_score >= thr)
lost_caught_pct = float(ep.lost_sales[caught].sum() / max(ep.lost_sales.sum(), 1e-9))
rule_lost_caught_pct = float(ep.lost_sales[ep.rule_flag].sum() / max(ep.lost_sales.sum(), 1e-9))
print(f"stockout episodes in backtest: {len(ep):,} | lost sales flagged a full lead time ahead: "
      f"model {lost_caught_pct:.1%} vs manual rule {rule_lost_caught_pct:.1%}")

# %% [markdown]
# ## Today's risk for every store-SKU → `gold.stockout_risk`

# %%
RISK_COLS = ["as_of_date", "store_id", "store_name", "region", "sku", "product_name", "category", "on_hand_eod",
             "inbound_within_lt", "forecast_daily", "avg_sales_last_7", "days_of_cover", "lead_time_days",
             "case_pack", "unit_price", "risk_score", "suggested_order_qty", "revenue_at_risk"]
today = ri[ri.as_of_date == max_date].copy()
today["at_risk"] = today.risk_score >= thr
try:
    spark.sql(f"ALTER TABLE {C}.gold.stockout_risk DROP ROW FILTER")  # re-applied by 03_governance
except Exception:
    pass
(spark.createDataFrame(today[RISK_COLS + ["at_risk"]]).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{C}.gold.stockout_risk"))
cand = today[today.at_risk].sort_values(["revenue_at_risk", "risk_score"], ascending=False).head(TOP_N_ALERTS)
(spark.createDataFrame(cand[RISK_COLS]).write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable(f"{C}.ml.alert_candidates"))
print(f"at-risk store-SKUs today: {int(today.at_risk.sum()):,}; alert candidates: {len(cand)}")
today[today.at_risk].groupby(["region", "category"]).size().unstack(fill_value=0)

# %% [markdown]
# ## GenAI explanation per alert with `ai_query` → `gold.replenishment_alerts`

# %%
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
  FROM c LEFT JOIN ctx7 USING (store_id, sku) LEFT JOIN late USING (store_id, sku))
SELECT concat(store_id, '-', sku, '-', date_format(as_of_date, 'yyyyMMdd')) AS alert_id, ctx.*,
       'open' AS status, current_timestamp() AS created_at,
       ai_query('{LLM_ENDPOINT}',
         format_string(
           'You are a grocery replenishment analyst writing to a store manager. In at most two short sentences explain '
           || 'why this item is likely to stock out before the next delivery, using only the facts given. Then on a new '
           || 'line give one specific action starting with "Action:". Facts: store %s (%s region); product %s (%s); '
           || 'on hand %d units; inbound within lead time %d units; forecast %.1f units/day vs %.1f units/day sold last '
           || 'week; days of cover %.1f vs supplier lead time %d days; promotion in next 7 days: %s; max forecast '
           || 'temperature next 7 days: %.0fF; late or overdue shipments: %d; suggested order %d units (case pack %d); '
           || 'revenue at risk $%.0f.',
           store_name, region, product_name, category, CAST(on_hand_eod AS INT), CAST(inbound_within_lt AS INT),
           forecast_daily, avg_sales_last_7, days_of_cover, CAST(lead_time_days AS INT),
           IF(promo_next_7 = 1, 'yes', 'no'), coalesce(max_temp_next_7, 0D), CAST(late_shipments AS INT),
           CAST(suggested_order_qty AS INT), CAST(case_pack AS INT), revenue_at_risk),
         modelParameters => named_struct('max_tokens', 160, 'temperature', 0.2)) AS llm_explanation
FROM ctx
""")
spark.sql(f"ALTER TABLE {C}.gold.replenishment_alerts ALTER COLUMN alert_id SET NOT NULL")
alerts = spark.table(f"{C}.gold.replenishment_alerts").toPandas()
print(f"{len(alerts)} alerts written; null explanations: {int(alerts.llm_explanation.isna().sum())}")
for r in alerts.head(5).itertuples():
    print(f"\n[{r.alert_id}] {r.store_name} / {r.product_name} risk={r.risk_score:.2f} order={r.suggested_order_qty}\n{r.llm_explanation}")

# %% [markdown]
# ## Baseline KPIs and impact summary (all numbers flow to the deck)

# %%
k = spark.sql(f"""
SELECT count(DISTINCT store_id) AS stores, count(DISTINCT sale_date) AS days,
       sum(stockout_days) / sum(store_sku_days) AS stockout_rate, sum(est_lost_sales) AS lost_sales
FROM {C}.gold.kpi_daily""").first()
skus = spark.sql(f"SELECT count(DISTINCT sku) FROM {C}.gold.daily_store_sku").first()[0]
annual_lost = float(k.lost_sales) * 365 / k.days
summary = {
    "stores": int(k.stores), "skus": int(skus), "days_of_history": int(k.days),
    "osa_baseline_pct": 1 - float(k.stockout_rate), "stockout_rate_pct": float(k.stockout_rate),
    "baseline_lost_sales_usd": float(k.lost_sales), "annual_lost_sales_usd": annual_lost,
    "alert_threshold": thr, "alert_precision_pct": prec, "alert_recall_pct": rec,
    "rule_precision_pct": rule_prec, "rule_recall_pct": rule_rec,
    "lost_sales_caught_pct": lost_caught_pct, "rule_lost_sales_caught_pct": rule_lost_caught_pct,
    "action_rate_assumption_pct": ACTION_RATE,
    "recoverable_annual_usd": annual_lost * lost_caught_pct * ACTION_RATE,
    "osa_projected_pct": 1 - float(k.stockout_rate) * (1 - lost_caught_pct * ACTION_RATE),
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
    with open(os.path.join(LOCAL_EVIDENCE, "alert_samples.md"), "w") as f:
        f.write(f"# Sample replenishment alerts with LLM explanations (endpoint `{LLM_ENDPOINT}`)\n\n")
        for r in alerts.head(10).itertuples():
            f.write(f"## {r.alert_id} — {r.store_name} ({r.region}) · {r.product_name}\n\n"
                    f"- risk {r.risk_score:.2f}, days of cover {r.days_of_cover:.1f} vs lead time {r.lead_time_days}d, "
                    f"suggested order {r.suggested_order_qty}, revenue at risk ${r.revenue_at_risk:,.0f}\n\n"
                    f"> {str(r.llm_explanation).strip()}\n\n")
```

- [ ] **Step 2: Execute locally**

Run: `scripts/run_notebooks.sh 02_score_and_explain`
Expected:
- The model's `lost_sales_caught_pct` is above the manual rule's.
- 200 or fewer alerts are written with 0 null explanations.
- `west_beverage_alerts_today` > 0, from the heat wave.
- The lost-sales estimate lands within roughly 60–140% of the ground truth.

If `ai_query` fails with an endpoint error, set `LLM_ENDPOINT` in `.env` to another listed `databricks-*` chat endpoint and rerun.

- [ ] **Step 3: Commit**

```bash
git add notebooks/src/02_score_and_explain.py notebooks/02_score_and_explain.ipynb evidence/impact_summary.json evidence/alert_samples.md evidence/notebook_runs.log
git commit -m "feat: stockout risk scoring, alert backtest, and ai_query explanations

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 9: Notebook 03 — Unity Catalog governance

**Files:**
- Create: `notebooks/src/03_governance.py`
- Output: `notebooks/03_governance.ipynb`

**Interfaces:**
- Consumes: `silver.stores`, `gold.stockout_risk`, `gold.replenishment_alerts`.
- Produces:
  - `freshmart.gold.store_directory`, with `store_manager_email` tagged `pii=email` and masked.
  - Functions `freshmart.gov.mask_email(STRING)` and `freshmart.gov.region_filter(STRING)`; the row filter on `gold.stockout_risk(region)`.
  - Groups `supply_chain_admins`, `regional_managers_{northeast,southeast,midwest,west}`, `freshmart_analysts`. The current user ends as a member of `supply_chain_admins`.
  - Grants for `freshmart_analysts`.

- [ ] **Step 1: Write `notebooks/src/03_governance.py`**

Start with a markdown title cell `# 03 · Govern with Unity Catalog: tags, masks, row filters, grants, lineage` and the standard first code cell (`import os, sys` / `sys.path.insert(0, os.path.abspath(".."))` / `from src.nb_bootstrap import bootstrap` / `bootstrap(globals())`). Then:

```python
# %%
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import iam
C = CATALOG
w = WorkspaceClient()
me = w.current_user.me()
REGIONS = ["northeast", "southeast", "midwest", "west"]
GROUPS = ["supply_chain_admins", "freshmart_analysts"] + [f"regional_managers_{r}" for r in REGIONS]

def ensure_group(name):
    found = list(w.groups.list(filter=f'displayName eq "{name}"'))
    return found[0] if found else w.groups.create(display_name=name)

groups = {g: ensure_group(g) for g in GROUPS}

def set_member(group, present):
    op = (iam.Patch(op=iam.PatchOp.ADD, path="members", value=[{"value": me.id}]) if present
          else iam.Patch(op=iam.PatchOp.REMOVE, path=f'members[value eq "{me.id}"]'))
    try:
        w.groups.patch(groups[group].id, operations=[op],
                       schemas=[iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP])
    except Exception as e:
        print(f"(membership change {group} present={present}: {e})")

def wait_for(sql, predicate, label, timeout=900):
    t0 = time.time()
    while True:
        rows = spark.sql(sql).collect()
        if predicate(rows) or time.time() - t0 > timeout:
            print(f"{label} after {time.time()-t0:.0f}s:")
            for r in rows:
                print("  ", r.asDict())
            return rows
        time.sleep(30)

print({g: groups[g].id for g in GROUPS})

# %% [markdown]
# ## Documented, tagged, masked store directory

# %%
spark.sql(f"""CREATE OR REPLACE TABLE {C}.gold.store_directory
COMMENT 'Governed store directory. store_manager_email is PII (masked for non-admins).'
AS SELECT store_id, store_name, region, sq_ft, store_manager_email FROM {C}.silver.stores""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {C}.gov.mask_email(email STRING) RETURNS STRING
COMMENT 'Shows full email only to supply_chain_admins'
RETURN CASE WHEN is_account_group_member('supply_chain_admins') OR is_member('supply_chain_admins') THEN email
            ELSE concat(substr(email, 1, 2), '***@', split(email, '@')[1]) END""")
spark.sql(f"""CREATE OR REPLACE FUNCTION {C}.gov.region_filter(region STRING) RETURNS BOOLEAN
COMMENT 'Admins see all regions; regional_managers_<region> see only their region'
RETURN is_account_group_member('supply_chain_admins') OR is_member('supply_chain_admins')
    OR is_account_group_member(concat('regional_managers_', lower(region)))
    OR is_member(concat('regional_managers_', lower(region)))""")
spark.sql(f"ALTER TABLE {C}.gold.store_directory ALTER COLUMN store_manager_email SET MASK {C}.gov.mask_email")
spark.sql(f"ALTER TABLE {C}.gold.store_directory ALTER COLUMN store_manager_email SET TAGS ('pii' = 'email')")
spark.sql(f"ALTER TABLE {C}.gold.store_directory SET TAGS ('domain' = 'supply_chain', 'data_classification' = 'confidential')")
spark.sql(f"ALTER TABLE {C}.gold.stockout_risk SET ROW FILTER {C}.gov.region_filter ON (region)")
spark.sql(f"ALTER TABLE {C}.gold.stockout_risk SET TAGS ('domain' = 'supply_chain')")
for tbl, col, comment in [
    ("stockout_risk", "risk_score", "Probability demand over supplier lead time exceeds available stock"),
    ("stockout_risk", "days_of_cover", "Available units / forecast daily demand (capped at 999)"),
    ("stockout_risk", "suggested_order_qty", "Units to order: forecast over lead time + review period + safety stock - available, rounded to case pack"),
    ("replenishment_alerts", "llm_explanation", "Foundation Model explanation and recommended action (ai_query)"),
    ("replenishment_alerts", "revenue_at_risk", "Expected unmet demand over lead time x unit price, USD"),
]:
    spark.sql(f"ALTER TABLE {C}.gold.{tbl} ALTER COLUMN {col} COMMENT '{comment}'")
spark.sql(f"COMMENT ON TABLE {C}.gold.stockout_risk IS 'Today''s stockout risk for every store-SKU (row-filtered by region)'")

# %% [markdown]
# ## Prove the policies: no group → masked & no rows; regional manager → one region; admin → everything

# %%
for g in GROUPS:
    set_member(g, False)
EMAIL_SQL = f"SELECT store_id, region, store_manager_email FROM {C}.gold.store_directory ORDER BY store_id LIMIT 3"
REGION_SQL = f"SELECT region, count(*) AS store_skus FROM {C}.gold.stockout_risk GROUP BY region ORDER BY region"
wait_for(EMAIL_SQL, lambda rs: all("***" in r.store_manager_email for r in rs), "No groups — email masked")
wait_for(REGION_SQL, lambda rs: len(rs) == 0, "No groups — stockout_risk rows visible")

# %%
set_member("regional_managers_northeast", True)
wait_for(REGION_SQL, lambda rs: [r.region for r in rs] == ["Northeast"], "Regional manager (Northeast)")

# %%
set_member("supply_chain_admins", True)
wait_for(REGION_SQL, lambda rs: len(rs) == 4, "Supply chain admin — all regions")
wait_for(EMAIL_SQL, lambda rs: all("***" not in r.store_manager_email for r in rs), "Supply chain admin — email unmasked")
set_member("regional_managers_northeast", False)

# %% [markdown]
# ## Least-privilege grants, metadata, and lineage

# %%
spark.sql(f"GRANT USE CATALOG ON CATALOG {C} TO `freshmart_analysts`")
spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA {C}.gold TO `freshmart_analysts`")
spark.sql(f"SHOW GRANTS ON SCHEMA {C}.gold").show(truncate=False)
spark.sql(f"DESCRIBE TABLE EXTENDED {C}.gold.store_directory").show(60, truncate=False)
spark.sql(f"""SELECT tag_name, tag_value, column_name FROM {C}.information_schema.column_tags
WHERE table_name = 'store_directory'""").show(truncate=False)

# %%
spark.sql(f"""
SELECT source_table_full_name, target_table_full_name, max(event_time) AS last_seen
FROM system.access.table_lineage
WHERE target_table_catalog = '{C}' AND source_table_full_name IS NOT NULL
GROUP BY ALL ORDER BY target_table_full_name
""").show(100, truncate=False)
```

- [ ] **Step 2: Execute locally**

Run: `scripts/run_notebooks.sh 03_governance`
Expected outputs show, in order:
1. Masked emails (`ma***@freshmart.example`) and 0 stockout_risk rows.
2. Northeast only.
3. All 4 regions and unmasked emails.

If group membership never propagates within 15 minutes, keep the output as it is. Add a markdown cell noting the propagation lag, and rerun the notebook later.

Lineage may be empty on the first run because system tables lag. Task 13 re-dumps it.

- [ ] **Step 3: Commit**

```bash
git add notebooks/src/03_governance.py notebooks/03_governance.ipynb evidence/notebook_runs.log
git commit -m "feat: UC governance — PII tag, column mask, regional row filter, grants

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 10: Notebook 04 — Lakebase serving and closed-loop write-back

**Files:**
- Create: `notebooks/src/04_lakebase_and_loop.py`
- Output: `notebooks/04_lakebase_and_loop.ipynb`, `evidence/lakebase_queries.md`

**Interfaces:**
- Consumes: Lakebase instance `freshmart-lb` (Task 6); `gold.replenishment_alerts`; `app.backend.connect_lakebase/load_alerts/record_action`.
- Produces:
  - UC database catalog `freshmart_ops` → Postgres DB `freshmart`.
  - Synced table `freshmart_ops.public.replenishment_alerts_synced` (snapshot, PK `alert_id`).
  - Postgres `app.alert_actions`.
  - Views `freshmart.gold.alert_actions_latest` and `freshmart.gold.alert_action_kpis(as_of_date, region, alerts, actioned, approved_or_adjusted, minutes_to_action, revenue_protected)`.

- [ ] **Step 1: Write `notebooks/src/04_lakebase_and_loop.py`**

Start with a markdown title cell `# 04 · Serve alerts from Lakebase and close the loop` and the standard first code cell (`import os, sys` / `sys.path.insert(0, os.path.abspath(".."))` / `from src.nb_bootstrap import bootstrap` / `bootstrap(globals())`). Then:

```python
# %%
import time, uuid
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.database import (DatabaseCatalog, NewPipelineSpec, SyncedDatabaseTable,
                                             SyncedTableSchedulingPolicy, SyncedTableSpec)
from app import backend
C, INSTANCE, PGDB, OPS = CATALOG, "freshmart-lb", "freshmart", "freshmart_ops"
SYNCED = f"{OPS}.public.replenishment_alerts_synced"
w = WorkspaceClient()
inst = w.database.get_database_instance(INSTANCE)
print("instance:", inst.name, inst.state, "capacity:", inst.capacity)

# %%
try:
    w.database.get_database_catalog(OPS)
    print("database catalog exists:", OPS)
except Exception:
    w.database.create_database_catalog(DatabaseCatalog(name=OPS, database_instance_name=INSTANCE,
                                                       database_name=PGDB, create_database_if_not_exists=True))
    print("created database catalog:", OPS)

# %% [markdown]
# ## Sync gold alerts into Lakebase (snapshot)

# %%
try:
    st = w.database.get_synced_database_table(SYNCED)
    pid = st.data_synchronization_status.pipeline_id
    w.pipelines.start_update(pid, full_refresh=True)
    print("refreshing existing synced table via pipeline", pid)
except Exception:
    w.database.create_synced_database_table(SyncedDatabaseTable(
        name=SYNCED,
        spec=SyncedTableSpec(source_table_full_name=f"{C}.gold.replenishment_alerts", primary_key_columns=["alert_id"],
                             scheduling_policy=SyncedTableSchedulingPolicy.SNAPSHOT,
                             new_pipeline_spec=NewPipelineSpec(storage_catalog=C, storage_schema="ops"))))
    print("created synced table", SYNCED)
for _ in range(60):
    st = w.database.get_synced_database_table(SYNCED)
    state = str(st.data_synchronization_status.detailed_state)
    print(time.strftime("%H:%M:%S"), state)
    if "ONLINE" in state and "PROVISIONING" not in state and "UPDATING" not in state:
        break
    time.sleep(30)

# %% [markdown]
# ## Operational table for manager actions (native Postgres)

# %%
conn = backend.connect_lakebase(w, INSTANCE, PGDB)
with conn.cursor() as cur:
    cur.execute("""CREATE SCHEMA IF NOT EXISTS app;
    CREATE TABLE IF NOT EXISTS app.alert_actions (
      action_id bigserial PRIMARY KEY,
      alert_id text NOT NULL,
      action text NOT NULL CHECK (action IN ('approve','adjust','dismiss')),
      adjusted_qty integer CHECK (adjusted_qty IS NULL OR adjusted_qty > 0),
      actor text NOT NULL,
      note text,
      acted_at timestamptz NOT NULL DEFAULT now());
    CREATE INDEX IF NOT EXISTS alert_actions_alert_idx ON app.alert_actions (alert_id, acted_at DESC);""")
    cur.execute("SELECT count(*) FROM public.replenishment_alerts_synced")
    print("alerts in Lakebase:", cur.fetchone()[0])

# %% [markdown]
# ## Low-latency reads the app will use

# %%
timings = []
for region in [None, "West", "Northeast"]:
    t0 = time.perf_counter()
    rows = backend.load_alerts(conn, region=region)
    timings.append((region or "all", len(rows), round((time.perf_counter() - t0) * 1000, 1)))
print("region | rows | ms"); [print(t) for t in timings]
for r in backend.load_alerts(conn, region="West")[:3]:
    print({k: r[k] for k in ("alert_id", "product_name", "risk_score", "suggested_order_qty", "last_action")})

# %% [markdown]
# ## Simulated store-manager morning: approve / adjust / dismiss (writes to Lakebase)

# %%
rows = backend.load_alerts(conn)
actor = "demo.store.manager@freshmart.example"
plan = [(r["alert_id"], "approve", None) for r in rows[:5]] + \
       [(r["alert_id"], "adjust", int(r["suggested_order_qty"]) + int(r.get("case_pack") or 6)) for r in rows[5:7]] + \
       [(rows[7]["alert_id"], "dismiss", None)]
ids = [backend.record_action(conn, a, act, actor, q, note="demo run") for a, act, q in plan]
# Same alert actioned twice: approve, then adjust → the adjust must win.
dup = rows[8]["alert_id"]
backend.record_action(conn, dup, "approve", actor)
time.sleep(1)
backend.record_action(conn, dup, "adjust", actor, adjusted_qty=48, note="manager override")
latest = {r["alert_id"]: r for r in backend.load_alerts(conn)}
assert latest[dup]["last_action"] == "adjust" and latest[dup]["last_qty"] == 48, latest[dup]
for bad in [("x", "delete", None), ("x", "adjust", 0)]:
    try:
        backend.record_action(conn, bad[0], bad[1], actor, bad[2]); raise AssertionError("should reject")
    except ValueError as e:
        print("rejected as expected:", e)
print(f"wrote {len(ids) + 2} actions; latest-wins check passed for {dup}")

# %% [markdown]
# ## Close the loop: read Lakebase actions back in the lakehouse via the UC database catalog

# %%
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.alert_actions_latest
COMMENT 'Latest store-manager action per alert (from Lakebase app.alert_actions)'
AS SELECT * FROM (
  SELECT a.*, row_number() OVER (PARTITION BY alert_id ORDER BY acted_at DESC, action_id DESC) AS rn
  FROM {OPS}.app.alert_actions a) WHERE rn = 1""")
spark.sql(f"""CREATE OR REPLACE VIEW {C}.gold.alert_action_kpis
COMMENT 'Alert follow-through KPIs: actioned share, time to action, revenue protected'
AS SELECT al.as_of_date, al.region, count(*) AS alerts, count(l.alert_id) AS actioned,
  sum(CASE WHEN l.action IN ('approve','adjust') THEN 1 ELSE 0 END) AS approved_or_adjusted,
  avg(CASE WHEN l.alert_id IS NOT NULL THEN (unix_timestamp(l.acted_at) - unix_timestamp(al.created_at)) / 60 END) AS minutes_to_action,
  sum(CASE WHEN l.action IN ('approve','adjust') THEN al.revenue_at_risk ELSE 0 END) AS revenue_protected
FROM {C}.gold.replenishment_alerts al LEFT JOIN {C}.gold.alert_actions_latest l USING (alert_id)
GROUP BY ALL""")
spark.sql(f"SELECT * FROM {OPS}.app.alert_actions ORDER BY action_id").show(truncate=False)
kp = spark.sql(f"SELECT * FROM {C}.gold.alert_action_kpis ORDER BY region")
kp.show(truncate=False)
dup_row = spark.sql(f"SELECT action, adjusted_qty FROM {C}.gold.alert_actions_latest WHERE alert_id = '{dup}'").first()
assert dup_row.action == "adjust" and dup_row.adjusted_qty == 48

# %%
if LOCAL_EVIDENCE:
    with open(os.path.join(LOCAL_EVIDENCE, "lakebase_queries.md"), "w") as f:
        f.write("# Lakebase evidence\n\n## Read latency (app query, Lakebase Postgres)\n\n| filter | rows | ms |\n|---|---|---|\n")
        f.writelines(f"| {a} | {b} | {c} |\n" for a, b, c in timings)
        f.write(f"\n## Write-back round trip\n\nWrote {len(ids) + 2} actions; latest-wins verified for `{dup}` (approve → adjust 48).\n\n")
        f.write("## Lakehouse view of Lakebase actions (`gold.alert_action_kpis`)\n\n")
        f.write(kp.toPandas().to_markdown(index=False))
conn.close()
```

`DataFrame.to_markdown` needs `tabulate`. It's already in `src/nb_bootstrap.PIP` for job runs; add it locally with `uv add tabulate`.

- [ ] **Step 2: Execute locally**

Run: `uv add tabulate && scripts/run_notebooks.sh 04_lakebase_and_loop`
Expected:
- The synced table is ONLINE with the same row count as `gold.replenishment_alerts`.
- Read timings are printed (typically under 100 ms).
- Both invalid actions are rejected, and both assertions pass.
- The KPI view shows actioned counts.

If `SyncedTableSchedulingPolicy`/`NewPipelineSpec` names differ in the installed SDK, check the `fe-databricks-tools:databricks-lakebase` skill and adjust the import names only.

- [ ] **Step 3: Commit**

```bash
git add notebooks/src/04_lakebase_and_loop.py notebooks/04_lakebase_and_loop.ipynb evidence/lakebase_queries.md evidence/notebook_runs.log pyproject.toml uv.lock notebooks/src/0*.py
git commit -m "feat: Lakebase synced alerts, action write-back, and lakehouse KPI loop

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 11: Genie space and natural-language evidence

**Files:**
- Create: `scripts/create_genie_space.py`, `scripts/sql/metric_view.sql`
- Evidence: `evidence/genie_transcript.md`, `.state/genie_space_id` (ignored)

**Interfaces:**
- Consumes: gold tables and views; `app.backend.ask_genie`; `scripts.sqlrun`.
- Produces: Genie space id (printed and saved to `.state/genie_space_id`); metric view `freshmart.gold.store_kpis_metrics`.

- [ ] **Step 1: Write `scripts/sql/metric_view.sql`**

```sql
CREATE OR REPLACE VIEW freshmart.gold.store_kpis_metrics
WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: freshmart.gold.kpi_daily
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
```

- [ ] **Step 2: Write `scripts/create_genie_space.py`**

```python
"""Create the FreshMart Genie space and record a benchmark Q&A transcript as evidence."""
from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.backend import ask_genie  # noqa: E402
from scripts.sqlrun import run_sql, split_statements, to_markdown  # noqa: E402

C = "freshmart"
TABLES = [f"{C}.gold.{t}" for t in ["daily_store_sku", "kpi_daily", "stockout_risk", "replenishment_alerts",
                                     "store_directory", "dim_products", "alert_action_kpis"]]
INSTRUCTIONS = """FreshMart is a 50-store grocery chain. Definitions:
- On-shelf availability (OSA) = 1 - stockout_days / store_sku_days (kpi_daily) or 1 - avg(stockout_flag) (daily_store_sku).
- A stockout is a store-SKU-day with on_hand_eod = 0 (stockout_flag = true).
- Lost sales = est_lost_sales (USD): unmet expected demand x price on stockout days.
- "At risk" items are rows of stockout_risk with at_risk = true; risk_score is a probability 0-1.
- Open alerts live in replenishment_alerts; manager follow-through is in alert_action_kpis.
- "Last week" means the 7 days ending at the latest sale_date in daily_store_sku. Currency is USD."""
QUESTIONS = [
    "Which 10 stores had the highest estimated lost sales in the last 30 days?",
    "What was on-shelf availability by region over the last 7 days?",
    "Which Beverages SKUs in the West region are most at risk of stocking out, and why might that be?",
    "How much revenue is at risk across today's replenishment alerts, by category?",
    "How many alerts have store managers actioned, and what is the average minutes to action?",
    "Do promotions increase the stockout rate? Compare stockout rate on promo vs non-promo days.",
]


def create_space(w, warehouse_id: str, tables: list[str]) -> str:
    space = {
        "version": 1,
        "config": {"sample_questions": [{"id": uuid.uuid4().hex, "question": [q]} for q in QUESTIONS[:4]]},
        "data_sources": {"tables": sorted([{"identifier": t} for t in tables], key=lambda x: x["identifier"])},
        "instructions": {"text_instructions": [{"id": uuid.uuid4().hex, "content": [INSTRUCTIONS]}]},
    }
    body = {"warehouse_id": warehouse_id, "title": "FreshMart Replenishment",
            "description": "Ask about stockouts, on-shelf availability, lost sales, and replenishment alerts.",
            "serialized_space": json.dumps(space)}
    resp = w.api_client.do("POST", "/api/2.0/genie/spaces", body=body)
    return resp["space_id"]


def main() -> int:
    from databricks.sdk import WorkspaceClient

    ap = argparse.ArgumentParser()
    ap.add_argument("--space-id", help="reuse an existing space instead of creating one")
    a = ap.parse_args()
    w, wh = WorkspaceClient(), os.environ["DATABRICKS_WAREHOUSE_ID"]
    tables = list(TABLES)
    notes = []
    try:
        for stmt in split_statements((ROOT / "scripts/sql/metric_view.sql").read_text()):
            run_sql(w, wh, stmt)
        tables.append(f"{C}.gold.store_kpis_metrics")
        notes.append("Metric view `gold.store_kpis_metrics` created and added to the space.")
    except Exception as e:
        notes.append(f"Metric view not created on this workspace (`{e}`); space uses tables only.")
    space_id = a.space_id or create_space(w, wh, tables)
    Path(ROOT / ".state").mkdir(exist_ok=True)
    (ROOT / ".state/genie_space_id").write_text(space_id)
    print("genie space:", space_id)

    out = ["# Genie benchmark transcript\n", "Space: `FreshMart Replenishment` over:\n",
           *[f"- `{t}`" for t in tables], "", *notes, ""]
    for i, q in enumerate(QUESTIONS, 1):
        try:
            r = ask_genie(w, space_id, q)
            out += [f"## Q{i}. {q}\n", f"**Genie:** {r['text'] or r['description'] or ''}\n",
                    f"```sql\n{r['sql'] or '-- no SQL returned'}\n```\n",
                    to_markdown(r["columns"], r["rows"], max_rows=10), ""]
        except Exception as e:
            out += [f"## Q{i}. {q}\n", f"**Error:** `{e}`\n"]
        print(f"Q{i} done")
    (ROOT / "evidence/genie_transcript.md").write_text("\n".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

- [ ] **Step 3: Run**

Run: `set -a; source .env; set +a; uv run python scripts/create_genie_space.py`
Expected: a space id is printed, and `evidence/genie_transcript.md` has 6 questions, each with SQL and result rows. If the create call rejects `serialized_space`, retry with only `data_sources` in the payload and add the instructions in the UI. Record that in the README. Review the transcript; if an answer is wrong, add a clarifying line to `INSTRUCTIONS` and rerun with `--space-id $(cat .state/genie_space_id)` after patching the space. Patch with `w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{id}", body={"serialized_space": ...})`, or edit the instructions in the UI.

- [ ] **Step 4: Commit**

```bash
git add scripts/create_genie_space.py scripts/sql/metric_view.sql evidence/genie_transcript.md
git commit -m "feat: Genie space with metric view and benchmark transcript

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 12: Databricks App (Streamlit) — deploy and smoke evidence

**Files:**
- Create: `app/app.py`, `app/app.yaml`, `app/requirements.txt`, `resources/app.yml`, `scripts/grant_app_access.py`, `scripts/app_smoke.py`
- Evidence: `evidence/app_api_responses.md`, `evidence/app_logs.txt`

**Interfaces:**
- Consumes: `app.backend` (Task 4); Lakebase objects (Task 10); Genie space id (Task 11).
- Produces: app `freshmart-replenishment`, whose service principal has Lakebase grants on `app.*` and `public.replenishment_alerts_synced`, plus UC read on `freshmart.gold` and membership in `supply_chain_admins`.

- [ ] **Step 1: Write the app**

`app/requirements.txt`:
```
databricks-sdk>=0.60
psycopg[binary]>=3.2
pandas>=2.2
```

`app/app.yaml`:
```yaml
command: ["streamlit", "run", "app.py", "--server.headless", "true"]
env:
  - name: GENIE_SPACE_ID
    valueFrom: genie-space
  - name: LAKEBASE_INSTANCE
    value: freshmart-lb
  - name: LAKEBASE_DB
    value: freshmart
```

`app/app.py`:
```python
"""FreshMart Replenishment: store-manager alert queue (Lakebase) + Ask FreshMart (Genie)."""
import os

import pandas as pd
import streamlit as st
from databricks.sdk import WorkspaceClient

import backend

st.set_page_config(page_title="FreshMart Replenishment", page_icon="🛒", layout="wide")
INSTANCE = os.environ.get("LAKEBASE_INSTANCE", "freshmart-lb")
DB = os.environ.get("LAKEBASE_DB", "freshmart")
SPACE_ID = os.environ.get("GENIE_SPACE_ID", "")
w = WorkspaceClient()
headers = st.context.headers
actor = headers.get("X-Forwarded-Email") or headers.get("X-Forwarded-Preferred-Username") or "store.manager"


@st.cache_resource(ttl=1800)
def get_conn():
    return backend.connect_lakebase(w, INSTANCE, DB)


def run_with_retry(fn, *args, **kwargs):
    try:
        return fn(get_conn(), *args, **kwargs)
    except Exception:
        get_conn.clear()  # token expiry or dropped connection: reconnect once
        return fn(get_conn(), *args, **kwargs)


st.title("🛒 FreshMart Replenishment")
st.caption("Stockout alerts scored by the demand-forecast model, explained by GenAI, served from Lakebase.")

try:
    all_rows = run_with_retry(backend.load_alerts)
except Exception as e:
    st.error(f"Could not reach the alert store (Lakebase): {e}")
    all_rows = []

k = backend.kpis(all_rows)
c1, c2, c3 = st.columns(3)
c1.metric("Store-SKUs at risk (top alerts)", f"{k['at_risk']:,}")
c2.metric("Revenue at risk over lead time", f"${k['revenue_at_risk']:,.0f}")
c3.metric("Alerts actioned", f"{k['actioned_pct']:.0%}")

queue_tab, genie_tab = st.tabs(["Alert queue", "Ask FreshMart"])

with queue_tab:
    df = pd.DataFrame(all_rows)
    if df.empty:
        st.info("No open alerts.")
    else:
        f1, f2, f3 = st.columns(3)
        region = f1.selectbox("Region", ["All"] + sorted(df.region.unique()))
        stores = sorted(df[df.region == region].store_id.unique()) if region != "All" else sorted(df.store_id.unique())
        store = f2.selectbox("Store", ["All"] + stores)
        category = f3.selectbox("Category", ["All"] + sorted(df.category.unique()))
        rows = run_with_retry(backend.load_alerts, region=None if region == "All" else region,
                              store_id=None if store == "All" else store,
                              category=None if category == "All" else category)
        view = pd.DataFrame(rows)
        if view.empty:
            st.info("No alerts match these filters.")
        else:
            st.dataframe(view[["alert_id", "store_name", "product_name", "category", "days_of_cover", "lead_time_days",
                               "risk_score", "suggested_order_qty", "revenue_at_risk", "last_action"]],
                         hide_index=True, use_container_width=True,
                         column_config={"risk_score": st.column_config.ProgressColumn("risk", min_value=0, max_value=1),
                                        "revenue_at_risk": st.column_config.NumberColumn(format="$%.0f"),
                                        "days_of_cover": st.column_config.NumberColumn(format="%.1f")})
            sel = st.selectbox("Review alert", view.alert_id.tolist())
            r = view[view.alert_id == sel].iloc[0]
            st.markdown(f"**{r.product_name}** at **{r.store_name}** — on hand {int(r.on_hand_eod)}, "
                        f"inbound {int(r.inbound_within_lt)}, forecast {r.forecast_daily:.1f}/day, "
                        f"lead time {int(r.lead_time_days)} days")
            st.info(r.llm_explanation or "No explanation available.")
            with st.form("action"):
                action = st.radio("Decision", ["approve", "adjust", "dismiss"], horizontal=True)
                qty = st.number_input("Order quantity", min_value=1, value=max(1, int(r.suggested_order_qty)), step=1)
                note = st.text_input("Note (optional)")
                if st.form_submit_button("Submit"):
                    try:
                        aid = run_with_retry(backend.record_action, sel, action, actor,
                                             adjusted_qty=int(qty) if action == "adjust" else None, note=note or None)
                        st.success(f"Recorded {action} for {sel} (action #{aid}).")
                    except ValueError as e:
                        st.warning(str(e))
                    except Exception as e:
                        st.error(f"Could not save the action: {e}")

with genie_tab:
    if not SPACE_ID:
        st.warning("Genie space is not configured.")
    else:
        token = headers.get("X-Forwarded-Access-Token")
        gw = WorkspaceClient(host=w.config.host, token=token, auth_type="pat") if token else w
        st.caption("Answers run with your permissions when on-behalf-of-user auth is enabled; regional row filters apply.")
        q = st.chat_input("e.g. Which West stores are at risk of running out of beverages this week?")
        if q:
            st.chat_message("user").write(q)
            with st.chat_message("assistant"):
                try:
                    with st.spinner("Asking Genie..."):
                        ans = backend.ask_genie(gw, SPACE_ID, q)
                    st.write(ans["text"] or ans["description"] or "")
                    if ans["rows"]:
                        st.dataframe(pd.DataFrame(ans["rows"], columns=ans["columns"]), hide_index=True)
                    if ans["sql"]:
                        with st.expander("Generated SQL"):
                            st.code(ans["sql"], language="sql")
                except Exception as e:
                    st.error(f"Genie is unavailable right now: {e}")
```

`app.py` runs from the `app/` directory, so `import backend` resolves to `app/backend.py`.

- [ ] **Step 2: Bundle resource** (`resources/app.yml`)

```yaml
resources:
  apps:
    freshmart_app:
      name: freshmart-replenishment
      description: FreshMart store-manager replenishment queue and Genie Q&A
      source_code_path: ../app
      user_api_scopes:
        - dashboards.genie
      resources:
        - name: database
          database:
            instance_name: ${resources.database_instances.freshmart_lb.name}
            database_name: freshmart
            permission: CAN_CONNECT_AND_CREATE
        - name: sql-warehouse
          sql_warehouse:
            id: ${var.warehouse_id}
            permission: CAN_USE
        - name: genie-space
          genie_space:
            name: FreshMart Replenishment
            space_id: ${var.genie_space_id}
            permission: CAN_RUN
```
If `bundle validate` rejects `user_api_scopes`, remove it; the app then falls back to service-principal auth for Genie. Note this in the README.

- [ ] **Step 3: Write `scripts/grant_app_access.py`**

```python
"""Grant the app's service principal Lakebase + UC access needed by the app and Genie."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.backend import connect_lakebase  # noqa: E402
from scripts.sqlrun import run_sql  # noqa: E402

from databricks.sdk import WorkspaceClient  # noqa: E402
from databricks.sdk.service import iam  # noqa: E402

w = WorkspaceClient()
app = w.apps.get("freshmart-replenishment")
sp = app.service_principal_client_id
print("app service principal:", sp)
conn = connect_lakebase(w, "freshmart-lb", "freshmart")
with conn.cursor() as cur:
    for stmt in [f'GRANT USAGE ON SCHEMA app TO "{sp}"',
                 f'GRANT SELECT, INSERT ON app.alert_actions TO "{sp}"',
                 f'GRANT USAGE, SELECT ON SEQUENCE app.alert_actions_action_id_seq TO "{sp}"',
                 f'GRANT USAGE ON SCHEMA public TO "{sp}"',
                 f'GRANT SELECT ON public.replenishment_alerts_synced TO "{sp}"']:
        cur.execute(stmt)
        print("pg:", stmt)
wh = os.environ["DATABRICKS_WAREHOUSE_ID"]
for stmt in [f"GRANT USE CATALOG ON CATALOG freshmart TO `{sp}`",
             f"GRANT USE SCHEMA, SELECT ON SCHEMA freshmart.gold TO `{sp}`",
             f"GRANT USE CATALOG ON CATALOG freshmart_ops TO `{sp}`",
             f"GRANT USE SCHEMA, SELECT ON SCHEMA freshmart_ops.app TO `{sp}`"]:
    run_sql(w, wh, stmt)
    print("uc:", stmt)
sp_obj = next(iter(w.service_principals.list(filter=f'applicationId eq "{sp}"')))
grp = next(iter(w.groups.list(filter='displayName eq "supply_chain_admins"')))
w.groups.patch(grp.id, operations=[iam.Patch(op=iam.PatchOp.ADD, path="members", value=[{"value": sp_obj.id}])],
               schemas=[iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP])
print("added app SP to supply_chain_admins (HQ view for service-principal Genie calls)")
```

- [ ] **Step 4: Write `scripts/app_smoke.py`**

```python
"""Record app deployment status and exercise the same backend calls the app makes."""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app import backend  # noqa: E402

from databricks.sdk import WorkspaceClient  # noqa: E402

w = WorkspaceClient()
app = w.apps.get("freshmart-replenishment")
out = ["# Databricks App evidence\n",
       f"- name: `{app.name}`",
       f"- app status: `{app.app_status.state if app.app_status else None}` — {app.app_status.message if app.app_status else ''}",
       f"- compute status: `{app.compute_status.state if app.compute_status else None}`",
       f"- active deployment: `{app.active_deployment.deployment_id if app.active_deployment else None}` "
       f"({app.active_deployment.status.state if app.active_deployment and app.active_deployment.status else None})",
       f"- resources: {[r.name for r in (app.resources or [])]}", ""]
conn = backend.connect_lakebase(w, "freshmart-lb", "freshmart")
t0 = time.perf_counter()
rows = backend.load_alerts(conn, region="West", category="Beverages")
ms = (time.perf_counter() - t0) * 1000
out += [f"## Alert queue query (West / Beverages): {len(rows)} rows in {ms:.0f} ms\n"]
for r in rows[:3]:
    out.append(f"- `{r['alert_id']}` {r['product_name']} @ {r['store_name']}: risk {float(r['risk_score']):.2f}, "
               f"order {r['suggested_order_qty']}, last action {r['last_action']}\n  > {r['llm_explanation']}")
out.append(f"\n## KPI header\n\n`{backend.kpis(backend.load_alerts(conn))}`\n")
if rows:
    aid = backend.record_action(conn, rows[0]["alert_id"], "approve", "smoke.test@freshmart.example", note="smoke")
    out.append(f"## Write-back\n\nRecorded approve for `{rows[0]['alert_id']}` → action_id {aid}\n")
space = (ROOT / ".state/genie_space_id").read_text().strip()
ans = backend.ask_genie(w, space, "Which West stores have the most beverage alerts today?")
out += ["## Ask FreshMart (Genie)\n", f"**Answer:** {ans['text'] or ans['description']}\n",
        f"```sql\n{ans['sql']}\n```\n", f"rows: `{ans['rows'][:5]}`\n"]
(ROOT / "evidence/app_api_responses.md").write_text("\n".join(out))
print("\n".join(out))
```

- [ ] **Step 5: Deploy, grant, run, verify**

```bash
set -a; source .env; set +a
GENIE=$(cat .state/genie_space_id)
VARS="--var warehouse_id=$DATABRICKS_WAREHOUSE_ID --var llm_endpoint=$LLM_ENDPOINT --var genie_space_id=$GENIE"
databricks bundle validate $VARS && databricks bundle deploy $VARS
databricks bundle run freshmart_app $VARS 2>&1 | tee -a evidence/end_to_end_run.log
uv run python scripts/grant_app_access.py
uv run python scripts/app_smoke.py
databricks apps logs freshmart-replenishment --tail-lines 200 > evidence/app_logs.txt 2>&1 || databricks apps get freshmart-replenishment -o json > evidence/app_logs.txt
```
Expected: app status `RUNNING`, the smoke file shows alert rows, a write-back action id, and a Genie answer. Open the app URL (from `databricks apps get freshmart-replenishment`) in a browser. Submit one approve and one adjust, and confirm the KPI "Alerts actioned" moves. Ask one Genie question and confirm it answers.

- [ ] **Step 6: Commit**

```bash
git add app resources/app.yml scripts/grant_app_access.py scripts/app_smoke.py evidence/app_api_responses.md evidence/app_logs.txt evidence/end_to_end_run.log
git commit -m "feat: Streamlit Databricks App over Lakebase and Genie with smoke evidence

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 13: Orchestrated end-to-end job + final evidence dump

**Files:**
- Create: `resources/jobs.yml`, `scripts/summarize_job_run.py`
- Evidence: `evidence/end_to_end_run.log` (appended), `evidence/job_run_summary.md`, `evidence/table_row_counts.md`, `evidence/uc_lineage.md`, `evidence/mlflow_run.md`

**Interfaces:**
- Consumes: pipeline resource, notebooks `.ipynb`, variables.
- Produces: job `freshmart-e2e`: `ingest → train_forecast → score_and_explain → governance → lakebase_sync`.

- [ ] **Step 1: Write `resources/jobs.yml`**

```yaml
resources:
  jobs:
    freshmart_e2e:
      name: freshmart-e2e
      description: Daily FreshMart run — ingest, forecast, score + explain, govern, sync to Lakebase
      max_concurrent_runs: 1
      parameters:
        - name: catalog
          default: ${var.catalog}
        - name: llm_endpoint
          default: ${var.llm_endpoint}
      tasks:
        - task_key: ingest
          pipeline_task:
            pipeline_id: ${resources.pipelines.freshmart_ingest.id}
        - task_key: train_forecast
          depends_on: [{task_key: ingest}]
          notebook_task: {notebook_path: ../notebooks/01_train_forecast.ipynb}
        - task_key: score_and_explain
          depends_on: [{task_key: train_forecast}]
          notebook_task: {notebook_path: ../notebooks/02_score_and_explain.ipynb}
        - task_key: governance
          depends_on: [{task_key: score_and_explain}]
          notebook_task: {notebook_path: ../notebooks/03_governance.ipynb}
        - task_key: lakebase_sync
          depends_on: [{task_key: governance}]
          notebook_task: {notebook_path: ../notebooks/04_lakebase_and_loop.ipynb}
```
Notebook tasks without a cluster run on serverless. Notebooks read `catalog`/`llm_endpoint` through `dbutils.widgets.get`, which job parameters populate.

- [ ] **Step 2: Write `scripts/summarize_job_run.py`**

```python
"""Summarize a Lakeflow Jobs run (tasks, states, durations) as Markdown evidence."""
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk import WorkspaceClient

log = Path("evidence/end_to_end_run.log").read_text()
ids = re.findall(r"/runs?/(\d+)", log)
run_id = int(sys.argv[1]) if len(sys.argv) > 1 else int(ids[-1])
w = WorkspaceClient()
run = w.jobs.get_run(run_id)
ts = lambda ms: datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if ms else ""  # noqa: E731
lines = [f"# Job run summary: `{run.run_name}` (run {run_id})\n",
         f"- result: **{run.state.result_state}** ({run.state.life_cycle_state})",
         f"- started: {ts(run.start_time)} UTC, ended: {ts(run.end_time)} UTC\n",
         "| task | result | start (UTC) | duration (min) |", "|---|---|---|---|"]
for t in sorted(run.tasks or [], key=lambda t: t.start_time or 0):
    dur = ((t.end_time or 0) - (t.start_time or 0)) / 60000 if t.end_time else 0
    lines.append(f"| {t.task_key} | {t.state.result_state} | {ts(t.start_time)} | {dur:.1f} |")
Path("evidence/job_run_summary.md").write_text("\n".join(lines) + "\n")
print("\n".join(lines))
```

- [ ] **Step 3: Deploy and run the job**

```bash
set -a; source .env; set +a
VARS="--var warehouse_id=$DATABRICKS_WAREHOUSE_ID --var llm_endpoint=$LLM_ENDPOINT --var genie_space_id=$(cat .state/genie_space_id)"
databricks bundle deploy $VARS
databricks bundle run freshmart_e2e $VARS 2>&1 | tee -a evidence/end_to_end_run.log
uv run python scripts/summarize_job_run.py
```
Expected: all 5 tasks are `SUCCESS`. If a notebook task fails on missing packages, check the bootstrap `pip install` list. If it fails on imports from `src`/`app`, confirm in the run output that the notebook working directory is `notebooks/`. Fix the cause, rerun, and keep both runs in the log as honest evidence.

- [ ] **Step 4: Final evidence dump**

```bash
uv run python scripts/dump_evidence.py tables
uv run python scripts/dump_evidence.py lineage
uv run python scripts/dump_evidence.py mlflow
```
Expected: row counts are non-zero for every table. Lineage shows edges such as `silver.pos_sales → gold.daily_store_sku` and `gold.replenishment_alerts → ...`. MLflow shows version(s) with alias `champion`.

- [ ] **Step 5: Commit**

```bash
git add resources/jobs.yml scripts/summarize_job_run.py evidence/
git commit -m "feat: orchestrated end-to-end Lakeflow job and final evidence dump

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 14: Business deck and README

**Files:**
- Create: `scripts/render_deck.py`, `deck/template.md`, `README.md`
- Test: `tests/test_render_deck.py`
- Output: `deck/FreshMart_Stockout_Prevention.md`, `deck/FreshMart_Stockout_Prevention.pdf`

**Interfaces:**
- Consumes: `evidence/impact_summary.json`, `evidence/forecast_metrics.json`.
- Produces: `fmt(key, value) -> str` (suffix rules: `_usd` → `$1.2M`/`$350K`/`$900`, `_pct` → `12.3%`, other floats → 2 dp, ints → thousands separator); `render(template: str, values: dict) -> str`, which raises `KeyError` naming any `{{token}}` missing from values.

- [ ] **Step 1: Write failing test** (`tests/test_render_deck.py`)

```python
import pytest
from scripts.render_deck import fmt, render


def test_fmt_rules():
    assert fmt("annual_lost_sales_usd", 1_234_567) == "$1.2M"
    assert fmt("x_usd", 350_400) == "$350K"
    assert fmt("x_usd", 900) == "$900"
    assert fmt("alert_recall_pct", 0.4567) == "45.7%"
    assert fmt("stores", 50) == "50"
    assert fmt("alert_threshold", 0.35) == "0.35"


def test_render_replaces_and_fails_on_missing():
    assert render("A {{stores}} B {{x_pct}}", {"stores": 50, "x_pct": 0.5}) == "A 50 B 50.0%"
    with pytest.raises(KeyError, match="missing_key"):
        render("{{missing_key}}", {})
```

- [ ] **Step 2: Run to verify failure, then implement `scripts/render_deck.py`**

Run: `uv run pytest tests/test_render_deck.py -v` → FAIL.

```python
"""Render the business deck from run evidence so every number is traceable to the build."""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOKEN = re.compile(r"\{\{(\w+)\}\}")


def fmt(key: str, value) -> str:
    if key.endswith("_usd"):
        v = float(value)
        return f"${v / 1e6:.1f}M" if abs(v) >= 1e6 else f"${v / 1e3:.0f}K" if abs(v) >= 1e4 else f"${v:,.0f}"
    if key.endswith("_pct"):
        return f"{float(value) * 100:.1f}%"
    if isinstance(value, float):
        return f"{value:.2f}"
    if isinstance(value, int):
        return f"{value:,}"
    return str(value)


def render(template: str, values: dict) -> str:
    missing = sorted({k for k in TOKEN.findall(template) if k not in values})
    if missing:
        raise KeyError(f"deck tokens missing from evidence: {missing}")
    return TOKEN.sub(lambda m: fmt(m.group(1), values[m.group(1)]), template)


def main() -> int:
    values = {}
    for f in ["impact_summary.json", "forecast_metrics.json"]:
        values.update(json.loads((ROOT / "evidence" / f).read_text()))
    out = render((ROOT / "deck/template.md").read_text(), values)
    (ROOT / "deck/FreshMart_Stockout_Prevention.md").write_text(out)
    print("rendered deck/FreshMart_Stockout_Prevention.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
```

Run: `uv run pytest tests/test_render_deck.py -v` → 2 passed.

- [ ] **Step 3: Write `deck/template.md`** (Marp)

```markdown
---
marp: true
theme: default
paginate: true
---

# Recover {{recoverable_annual_usd}} a year in lost grocery sales
### FreshMart: predicting and preventing stockouts across {{stores}} stores

- Today FreshMart loses an estimated **{{annual_lost_sales_usd}} a year** to empty shelves (on-shelf availability **{{osa_baseline_pct}}**)
- AI alerts would have flagged **{{lost_sales_caught_pct}}** of those lost sales a full supplier lead time ahead (vs **{{rule_lost_sales_caught_pct}}** with today's manual rule)
- At a {{action_rate_assumption_pct}} manager action rate, that is **{{recoverable_annual_usd}} recovered per year** and OSA rising to **{{osa_projected_pct}}**

---

# The problem: shelves go empty before anyone knows

- Weekly manual ordering ignores promotions, heat waves, and late suppliers
- **{{stockout_rate_pct}}** of store-SKU-days end with zero stock; the gap is found on the shelf walk, too late to fix
- Each empty shelf loses that day's sale, and over time the shopper
- Data sits in silos: POS, inventory, supplier, and promo systems never meet

---

# What each leader needs

| | COO / VP Supply Chain (exec sponsor) | Director of Store Ops (domain owner) |
|---|---|---|
| KPI | Lost sales $, on-shelf availability, inventory cost | Stockouts per store-week, forecast accuracy, alert-to-action time |
| Today | {{annual_lost_sales_usd}}/yr lost, OSA {{osa_baseline_pct}} | Manual rule catches {{rule_recall_pct}} of stockouts |
| With this | {{recoverable_annual_usd}}/yr recovered, OSA {{osa_projected_pct}} | Forecast error (WAPE) down {{wape_improvement_pct}}; ranked, explained daily queue |

---

# One platform, one data journey

1. **Lakeflow:** POS, inventory, shipment, promo, and weather files ingested incrementally with built-in data-quality rules
2. **Unity Catalog:** one governed copy; PII masked, regional managers see only their region, lineage end to end
3. **ML:** demand forecast per store-SKU, registered and versioned in UC
4. **GenAI:** a plain-English "why at risk and what to do" for every alert
5. **Lakebase:** millisecond alert queue and manager decisions written back
6. **Genie + App:** managers act in one screen and ask questions in plain English

---

# A store manager's morning

1. Open **FreshMart Replenishment**: today's **{{alerts_today}}** highest-value alerts, **{{revenue_at_risk_today_usd}}** at risk
2. See *why*: e.g. a West heat wave next week will drive beverage demand ({{west_beverage_alerts_today}} West beverage alerts today)
3. **Approve**, **adjust**, or **dismiss** the suggested order; the decision is saved instantly
4. Ask Genie: *"Which West stores are at risk of running out of beverages this week?"*
5. HQ sees follow-through (actioned %, time to action, revenue protected) in the same lakehouse

---

# Proof: the model beats today's process

| Measure (28-day backtest) | Today's rule | AI alerts |
|---|---|---|
| Forecast error (WAPE) | {{wape_baseline}} (same day last week) | **{{wape_model}}** |
| Stockouts caught a lead time ahead (recall) | {{rule_recall_pct}} | **{{alert_recall_pct}}** |
| Alert precision | {{rule_precision_pct}} | **{{alert_precision_pct}}** |
| Lost sales flagged in time | {{rule_lost_sales_caught_pct}} | **{{lost_sales_caught_pct}}** |

The lost-sales estimate was validated against ground truth: within {{lost_sales_estimate_vs_truth_pct}} of actual.

---

# Trust and governance built in

- Store-manager emails tagged **PII** and masked unless you are a supply-chain admin
- **Row filters**: a regional manager sees only their region's risk, in SQL, Genie, and dashboards
- Lineage from raw file → forecast → alert → manager action, all in Unity Catalog
- Model versions, metrics, and the champion alias tracked in MLflow; every alert is reproducible

---

# The impact math (assumptions stated)

- Baseline: {{baseline_lost_sales_usd}} estimated lost sales over {{days_of_history}} days → **{{annual_lost_sales_usd}}/yr**
- Share flagged a full lead time ahead (backtest): **{{lost_sales_caught_pct}}**
- Assumed share of alerts acted on: **{{action_rate_assumption_pct}}** (to be measured in the pilot via actioned %)
- **Recoverable: {{recoverable_annual_usd}}/yr**; OSA {{osa_baseline_pct}} → {{osa_projected_pct}}
- Not counted: lower safety stock, less waste on Fresh, and retained shoppers

---

# Rollout plan

| Phase | Scope | Weeks | Exit criteria |
|---|---|---|---|
| Pilot | 5 stores, Beverages + Dairy | 6 | ≥ 60% alerts actioned; OSA gain vs control stores |
| Region | West region, all categories | 8 | Lost sales down vs prior year; manager NPS |
| Chain | All {{stores}} stores | 12 | Automated orders for approved high-confidence alerts |

---

# Asks

1. **Exec sponsor:** approve a 6-week pilot in 5 stores and name a store-ops lead
2. **Store Ops:** nominate 5 pilot store managers and agree on the control stores
3. **IT:** connect production POS and inventory feeds to Lakeflow (connectors already exist)
4. Review pilot results together in week 7: go/no-go for the West region
```

- [ ] **Step 4: Render the deck and PDF**

```bash
uv run python scripts/render_deck.py
npx -y @marp-team/marp-cli@latest deck/FreshMart_Stockout_Prevention.md --pdf --allow-local-files -o deck/FreshMart_Stockout_Prevention.pdf
```
Expected: the `.md` has no `{{` left (`grep -c '{{' deck/FreshMart_Stockout_Prevention.md` → 0) and the PDF exists. If Marp fails, submit the `.md`; the form accepts Markdown.

- [ ] **Step 5: Write `README.md`**

The README contains these sections, with real content pulled from the evidence files:

1. **Business problem and outcome.** Three sentences, plus the headline numbers from `impact_summary.json` written as literal values.
2. **Architecture.** The ASCII diagram from spec §4, updated for the weather feed and the notebook order.
3. **Stage → artifact → evidence.** A table with columns *stage*, *code*, and *evidence file*, one row per stage:
   - Lakeflow → `src/pipeline/*` → `evidence/pipeline_events.md`, `dq_expectations.md`
   - UC → `notebooks/03_governance.ipynb` → that notebook's outputs plus `uc_lineage.md`
   - ML → `01_train_forecast.ipynb` → `forecast_metrics.json`, `mlflow_run.md`
   - GenAI → `02_score_and_explain.ipynb` → `alert_samples.md`
   - Lakebase → `04_lakebase_and_loop.ipynb` → `lakebase_queries.md`
   - Genie → `scripts/create_genie_space.py` → `genie_transcript.md`
   - App → `app/` → `app_api_responses.md`, `app_logs.txt`
   - Orchestration → `resources/jobs.yml` → `job_run_summary.md`, `end_to_end_run.log`
4. **How to run.** `.env` setup, `uv sync`, generate and upload, `bundle deploy`, `bundle run freshmart_ingest`, `scripts/run_notebooks.sh 01_train_forecast 02_score_and_explain 03_governance 04_lakebase_and_loop`, the Genie script, the app deploy, and the job run.
5. **Deviations from the spec, and limitations.** Copy them from this plan's header, plus any fallbacks actually taken during the build.
6. **Data statement.** "All data is synthetic, generated by `src/data_gen/generate.py` (seed 42). No customer data."

- [ ] **Step 6: Commit**

```bash
git add scripts/render_deck.py tests/test_render_deck.py deck README.md
git commit -m "docs: business deck rendered from run evidence, and README

Co-authored-by: Isaac <no-reply@databricks.com>"
```

---

### Task 15: Scrub, verify, and publish to GitHub

**Files:**
- Modify: any files flagged by the scrubber

- [ ] **Step 1: Full test suite**

Run: `uv run pytest -v`
Expected: all tests pass (scrub 2, generator 7, forecast 2, risk 5, backend 8, sqlrun 2, render 2).

- [ ] **Step 2: Scrub and check for leaks**

```bash
uv run python scripts/scrub_outputs.py --fix
uv run python scripts/scrub_outputs.py --check && echo CLEAN
git grep -nE "dapi[0-9a-f]{20,}|DATABRICKS_TOKEN=|BEGIN (RSA|OPENSSH) PRIVATE KEY" || echo "no secrets"
git grep -n "$(databricks current-user me -o json | python3 -c 'import json,sys;print(json.load(sys.stdin)["userName"])')" || echo "no user email"
```
Expected: `CLEAN`, `no secrets`, `no user email`. Scrubbing notebooks after execution keeps them valid JSON, because only string contents change. Verify that with `uv run python -c "import json,glob;[json.load(open(f)) for f in glob.glob('notebooks/*.ipynb')]"`.

- [ ] **Step 3: Confirm cell outputs are present**

```bash
uv run python - <<'EOF'
import json, glob
for f in sorted(glob.glob("notebooks/*.ipynb")):
    nb = json.load(open(f)); code = [c for c in nb["cells"] if c["cell_type"] == "code"]
    print(f, "code cells:", len(code), "with outputs:", sum(1 for c in code if c.get("outputs")))
EOF
```
Expected: every notebook has outputs on nearly all code cells.

- [ ] **Step 4: Commit the scrubbed state**

```bash
git add -A && git commit -m "chore: scrub workspace identifiers from committed outputs

Co-authored-by: Isaac <no-reply@databricks.com>"
```

- [ ] **Step 5: Publish (requires explicit user confirmation first)**

Ask the user to confirm creating a **public** repo `stulib/retail-stockout-prevention`. Only after they say yes:
```bash
git branch -M main
gh repo create stulib/retail-stockout-prevention --public --source . --push \
  --description "FreshMart stockout prevention: Lakeflow, Unity Catalog, Lakebase, ML + GenAI, Genie, Databricks App (synthetic data)"
gh repo view stulib/retail-stockout-prevention --web=false
```
Expected: the repo URL is printed and the files are visible. Give the user the URL, the deck path (`deck/FreshMart_Stockout_Prevention.pdf`), and how to find this session ID for the optional form field.
