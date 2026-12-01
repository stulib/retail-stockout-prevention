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
# Tuned so full-scale stockout rate lands in the ~5-10% band (see tests).
DEFAULT_ORDER_UP_TO_EXTRA_DAYS = 7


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
        "start_date": [start + pd.to_timedelta(int(s), unit="D") for s in starts],
        "end_date": [start + pd.to_timedelta(int(s) + 6, unit="D") for s in starts],
        "discount_pct": rng.choice([0.1, 0.2, 0.3], n),
    })


def simulate(stores, products, promotions, weather, start, n_days, rng,
             order_up_to_extra_days=DEFAULT_ORDER_UP_TO_EXTRA_DAYS) -> dict[str, pd.DataFrame]:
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
        date = start + pd.to_timedelta(d, unit="D")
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
             order_up_to_extra_days=DEFAULT_ORDER_UP_TO_EXTRA_DAYS) -> GenerationResult:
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
    ap.add_argument("--order-up-to-extra-days", type=int, default=DEFAULT_ORDER_UP_TO_EXTRA_DAYS)
    ap.add_argument("--out", default="data")
    a = ap.parse_args()
    r = generate(a.stores, a.skus, a.days, a.seed, a.start_date,
                 order_up_to_extra_days=a.order_up_to_extra_days)
    counts = write_landing(r, Path(a.out))
    inv = r.frames["inventory"]
    print("rows per feed:", counts)
    print("dirty rows injected:", r.dirty_counts)
    print(f"stockout store-sku-days: {(inv.on_hand_eod == 0).mean():.2%}")
    print(f"date range: {inv.snapshot_date.min():%Y-%m-%d} .. {inv.snapshot_date.max():%Y-%m-%d}")


if __name__ == "__main__":
    main()
