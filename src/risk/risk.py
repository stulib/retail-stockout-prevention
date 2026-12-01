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


def expected_shortfall_units(available, mean_demand, sigma) -> np.ndarray:
    """Normal-loss expected unmet demand E[max(D - A, 0)] for D ~ N(mean_demand, sigma).

    With s = max(sigma, EPS) and z = (m - A) / s: s * (pdf(z) + z * cdf(z)). As s -> 0 this tends to max(m - A, 0).
    """
    a, m = _f(available), _f(mean_demand)
    s = np.maximum(_f(sigma), EPS)
    z = (m - a) / s
    loss = s * (norm.pdf(z) + z * norm.cdf(z))
    return np.maximum(np.nan_to_num(loss, nan=0.0, posinf=0.0, neginf=0.0), np.maximum(m - a, 0.0))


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
