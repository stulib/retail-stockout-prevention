"""Render the business deck from run evidence so every number is traceable to the build.

Values come from evidence/impact_summary.json and evidence/forecast_metrics.json (written by the notebooks),
plus a few values derived here from those keys (see derive()). Nothing is typed in by hand.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TOKEN = re.compile(r"\{\{(\w+)\}\}")
EVIDENCE_FILES = ["impact_summary.json", "forecast_metrics.json"]


def fmt(key: str, value) -> str:
    if re.search(r"_usd(_|$)", key):   # money, e.g. recoverable_annual_usd, rule_recoverable_annual_usd_at_policy
        v = float(value)
        sign, v = ("-" if v < 0 else ""), abs(v)
        return sign + (f"${v / 1e6:.1f}M" if v >= 1e6 else f"${v / 1e3:.0f}K" if v >= 1e4 else f"${v:,.0f}")
    if re.search(r"_pct(_|$)", key):
        return f"{float(value) * 100:.1f}%"
    if re.search(r"_per_day(_|$)", key) and not isinstance(value, int):   # alert loads, e.g. alerts_per_store_per_day_full
        return f"{float(value):.1f}"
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


HANDLING_MINUTES_PER_ALERT = 2   # the notebook's stated assumption behind the $2.00 handling cost per alert
RANKING_LABELS = {"revenue_at_risk": "revenue at risk", "risk_score": "stockout probability",
                  "expected_shortfall_usd": "expected lost-sales dollars",
                  "model_cover_days": "fewest days of cover on the forecast"}


def _check(name: str, actual: float, expected: float, why: str) -> None:
    if abs(actual - expected) > 1e-6 * max(abs(expected), 1.0):
        raise ValueError(f"{name} is not {why}")


def derive(ev: dict) -> dict:
    """Values computed from evidence keys (same annualised base and action rate as recoverable_annual_usd).

    Headline (the alert policy chosen on tune days: a ranking and a per-store daily queue size N, reported on the
    held-out eval days; the rule gets the same per-store N, so the two are compared at equal volume by construction):
    policy_alerts_per_year = N x stores x 365 (the same for model and rule)
    incremental_recoverable_annual_usd = recoverable_annual_usd (model) - rule_recoverable_annual_usd_at_policy
    net_incremental_annual_usd = policy_net_value_annual_usd - rule_policy_net_value_annual_usd (equal handling cost,
        so equal to the gross incremental)
    policy_shortfall_vs_rule_annual_usd = rule - model recoverable (positive when the rule's queue recovers more; lets
        the deck state a shortfall without a minus sign)

    Secondary (full threshold queue: every row at or above the alert threshold, larger than the app shows):
    full_queue_rule_recoverable_annual_usd = annual lost sales x share the simple-rule baseline flags at its natural
        volume x action rate
    full_queue_rule_widened_recoverable_annual_usd = same, with the rule widened to the model's full-queue volume
    full_queue_incremental_equal_volume_annual_usd = full_queue_recoverable_annual_usd - the widened rule value
    model_to_rule_flag_ratio = model full-queue alert volume / rule alert volume (held-out flag rates)
    Simple-rule baseline (reorder when days of cover < lead time) at its natural volume: uncapped, every rule-flagged
    row; same action-rate and full-prevention assumptions. It is a comparator built for this prototype, not FreshMart's
    status quo (weekly manual ordering, no alert queue). The todays_rule_* key names are kept for compatibility:
    rule_natural_alerts_per_store_per_day = rule_flag_rate_pct x store-SKUs per store (skus; every store carries every SKU)
    todays_rule_net_value_annual_usd = full_queue_rule_recoverable_annual_usd - that volume x stores x 365 x handling cost
    todays_rule_minus_policy_annual_usd = full_queue_rule_recoverable_annual_usd - recoverable_annual_usd (gross)
    todays_rule_net_minus_policy_net_annual_usd = todays_rule_net_value_annual_usd - policy_net_value_annual_usd
    manager_minutes_per_store_per_day = N x HANDLING_MINUTES_PER_ALERT
    rule_natural_minutes_per_store_per_day = rule_natural_alerts_per_store_per_day x HANDLING_MINUTES_PER_ALERT,
        rounded to whole minutes
    policy_queue_share_of_skus_pct = N / store-SKUs per store (comparable to the volume curve's flag rates)
    policy_ranking_label = plain-English name of the chosen ranking (unknown rankings fail)
    """
    annual, rate = ev["annual_lost_sales_usd"], ev["action_rate_assumption_pct"]
    model, rule = ev["recoverable_annual_usd"], ev["rule_recoverable_annual_usd_at_policy"]
    _check("recoverable_annual_usd", model, annual * ev["policy_model_lost_sales_caught_pct"] * rate,
           "annual lost sales x policy_model_lost_sales_caught_pct x action rate")
    _check("rule_recoverable_annual_usd_at_policy", rule, annual * ev["policy_rule_lost_sales_caught_pct"] * rate,
           "annual lost sales x policy_rule_lost_sales_caught_pct x action rate")
    alerts_per_year = int(ev["policy_alerts_per_store_per_day"]) * int(ev["stores"]) * 365
    handling = alerts_per_year * ev["handling_cost_per_alert_usd"]
    _check("policy_net_value_annual_usd", ev["policy_net_value_annual_usd"], model - handling,
           "recoverable minus N x stores x 365 x handling cost")
    _check("rule_policy_net_value_annual_usd", ev["rule_policy_net_value_annual_usd"], rule - handling,
           "rule recoverable minus N x stores x 365 x handling cost")
    fq_rule = annual * ev["rule_lost_sales_caught_pct"] * rate
    fq_widened = annual * ev["rule_lost_sales_caught_at_model_volume_pct"] * rate
    rule_natural = float(ev["rule_flag_rate_pct"]) * int(ev["skus"])
    todays_rule_net = fq_rule - rule_natural * int(ev["stores"]) * 365 * ev["handling_cost_per_alert_usd"]
    out = {"policy_alerts_per_year": alerts_per_year,
           "rule_natural_alerts_per_store_per_day": rule_natural,
           "todays_rule_net_value_annual_usd": todays_rule_net,
           "todays_rule_net_minus_policy_net_annual_usd": todays_rule_net - ev["policy_net_value_annual_usd"],
           "todays_rule_minus_policy_annual_usd": fq_rule - model,
           "policy_queue_share_of_skus_pct": int(ev["policy_alerts_per_store_per_day"]) / int(ev["skus"]),
           "rule_natural_minutes_per_store_per_day": int(round(rule_natural * HANDLING_MINUTES_PER_ALERT)),
           "manager_minutes_per_store_per_day": int(ev["policy_alerts_per_store_per_day"]) * HANDLING_MINUTES_PER_ALERT,
           **({"policy_ranking_label": RANKING_LABELS[ev["policy_ranking"]]} if "policy_ranking" in ev else {}),
           "incremental_recoverable_annual_usd": model - rule,
           "net_incremental_annual_usd": ev["policy_net_value_annual_usd"] - ev["rule_policy_net_value_annual_usd"],
           "policy_shortfall_vs_rule_annual_usd": rule - model,
           "full_queue_rule_recoverable_annual_usd": fq_rule,
           "full_queue_rule_widened_recoverable_annual_usd": fq_widened,
           "full_queue_incremental_equal_volume_annual_usd": ev["full_queue_recoverable_annual_usd"] - fq_widened,
           "model_to_rule_flag_ratio": ev["model_flag_rate_pct"] / ev["rule_flag_rate_pct"]}
    clash = sorted(k for k in out if k in ev)
    if clash:
        raise ValueError(f"derived keys already present in evidence: {clash}")
    return out


def load_values(root: Path = ROOT) -> dict:
    values: dict = {}
    for f in EVIDENCE_FILES:
        values.update(json.loads((root / "evidence" / f).read_text()))
    values.update(derive(values))
    return values


def main() -> int:
    out = render((ROOT / "deck/template.md").read_text(), load_values())
    (ROOT / "deck/FreshMart_Stockout_Prevention.md").write_text(out)
    print("rendered deck/FreshMart_Stockout_Prevention.md")
    return 0


if __name__ == "__main__":
    sys.exit(main())
