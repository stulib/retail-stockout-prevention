import numpy as np
from scipy.stats import norm
from src.risk.risk import (ceil_to_case_pack, choose_threshold, days_of_cover, expected_shortfall_units,
                           precision_recall, stockout_probability, suggested_order_qty)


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


def test_expected_shortfall_matches_normal_loss_formula():
    m, s, a = 10.0, 3.0, 8.0
    z = (m - a) / s
    expected = s * (norm.pdf(z) + z * norm.cdf(z))
    assert abs(expected_shortfall_units([a], [m], [s])[0] - expected) < 1e-12


def test_expected_shortfall_zero_sigma_is_deterministic_shortfall_and_finite():
    out = expected_shortfall_units([5, 10, 15, 0], [10, 10, 10, 0], [0, 0, 0, 0])
    assert np.allclose(out, [5, 0, 0, 0], atol=1e-5) and np.isfinite(out).all()
    tiny = expected_shortfall_units([7], [10], [1e-12])
    assert abs(tiny[0] - 3) < 1e-5
    assert np.isfinite(expected_shortfall_units([np.nan, 1], [np.inf, 1], [np.nan, -1])).all()


def test_expected_shortfall_nonnegative_and_monotone_decreasing_in_available():
    a = np.linspace(-5, 60, 200)
    out = expected_shortfall_units(a, np.full_like(a, 20.0), np.full_like(a, 4.0))
    assert (out >= 0).all() and (np.diff(out) <= 1e-12).all()
    assert out[0] > out[-1] and out[-1] < 1e-6
    # always at least the deterministic shortfall (Jensen)
    assert (out + 1e-9 >= np.maximum(20.0 - a, 0)).all()
