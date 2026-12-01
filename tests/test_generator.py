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


def test_mid_scale_stockout_rate_in_target_band():
    inv = generate(n_stores=10, n_skus=100, n_days=120, seed=42).frames["inventory"]
    rate = (inv.on_hand_eod == 0).mean()
    assert 0.04 < rate < 0.12, rate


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
    fc = w[(w.region == "West") & (w.weather_date > w.weather_date.min() + pd.to_timedelta(SMALL["n_days"] - 1, unit="D"))]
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
