import re

import pytest
from scripts.render_deck import ROOT, derive, fmt, load_values, render


def test_fmt_rules():
    assert fmt("annual_lost_sales_usd", 1_234_567) == "$1.2M"
    assert fmt("x_usd", 350_400) == "$350K"
    assert fmt("x_usd", 900) == "$900"
    assert fmt("alert_recall_pct", 0.4567) == "45.7%"
    assert fmt("stores", 50) == "50"
    assert fmt("alert_threshold", 0.35) == "0.35"


def test_fmt_wape_fraction_and_improvement():
    # wape_* are fractions rendered as decimals; the improvement is a fraction rendered as a percent
    assert fmt("wape_model", 0.3323581700650259) == "0.33"
    assert fmt("wape_baseline", 0.5061284298649337) == "0.51"
    assert fmt("wape_improvement_pct", 0.34333234322814155) == "34.3%"
    assert fmt("at_risk_today", 2537) == "2,537"


def test_render_replaces_and_fails_on_missing():
    assert render("A {{stores}} B {{x_pct}}", {"stores": 50, "x_pct": 0.5}) == "A 50 B 50.0%"
    with pytest.raises(KeyError, match="missing_key"):
        render("{{missing_key}}", {})


def _ev():
    return {"annual_lost_sales_usd": 1_000_000.0, "action_rate_assumption_pct": 0.7, "stores": 50,
            # chosen policy (selected on tune days), reported on held-out eval days; rule gets the same per-store N
            "policy_alerts_per_store_per_day": 4, "handling_cost_per_alert_usd": 2.0,
            "policy_model_lost_sales_caught_pct": 0.4, "policy_rule_lost_sales_caught_pct": 0.3,
            "recoverable_annual_usd": 280_000.0, "rule_recoverable_annual_usd_at_policy": 210_000.0,
            # handling: 4 x 50 x 365 x $2 = $146,000
            "policy_net_value_annual_usd": 134_000.0, "rule_policy_net_value_annual_usd": 64_000.0,
            # full threshold queue (secondary)
            "lost_sales_caught_pct": 0.8, "full_queue_recoverable_annual_usd": 560_000.0,
            "rule_lost_sales_caught_pct": 0.5, "rule_lost_sales_caught_at_model_volume_pct": 0.6,
            "model_flag_rate_pct": 0.1, "rule_flag_rate_pct": 0.05, "skus": 500}


def test_derive_incremental_and_alert_volume_use_policy_keys():
    ev = _ev()
    out = derive(ev)
    assert out["incremental_recoverable_annual_usd"] == pytest.approx(70_000.0)
    assert out["net_incremental_annual_usd"] == pytest.approx(70_000.0)   # same N, same handling cost
    assert out["policy_shortfall_vs_rule_annual_usd"] == pytest.approx(-70_000.0)
    assert out["policy_alerts_per_year"] == 73_000 and isinstance(out["policy_alerts_per_year"], int)
    assert "rule_recoverable_annual_usd" not in out and "app_policy_shortfall_vs_rule_annual_usd" not in out
    assert ev == _ev()  # input untouched


def test_derive_full_queue_secondary_comparison_and_queue_ratio():
    out = derive(_ev())
    # full threshold queue: rule as it runs 1M x 0.5 x 0.7; rule widened to the model's volume 1M x 0.6 x 0.7
    assert out["full_queue_rule_recoverable_annual_usd"] == pytest.approx(350_000.0)
    assert out["full_queue_rule_widened_recoverable_annual_usd"] == pytest.approx(420_000.0)
    assert out["full_queue_incremental_equal_volume_annual_usd"] == pytest.approx(140_000.0)
    assert out["model_to_rule_flag_ratio"] == pytest.approx(2.0)
    assert "incremental_equal_volume_annual_usd" not in out


def test_derive_rejects_recoverable_not_based_on_policy():
    ev = {**_ev(), "recoverable_annual_usd": 560_000.0}   # the full-queue value in the headline slot
    with pytest.raises(ValueError, match="policy_model_lost_sales_caught_pct"):
        derive(ev)


def test_derive_rejects_rule_value_not_based_on_policy():
    ev = {**_ev(), "rule_recoverable_annual_usd_at_policy": 350_000.0}
    with pytest.raises(ValueError, match="policy_rule_lost_sales_caught_pct"):
        derive(ev)


def test_derive_rejects_net_value_not_net_of_handling_cost():
    ev = {**_ev(), "policy_net_value_annual_usd": 280_000.0}   # gross in the net slot
    with pytest.raises(ValueError, match="handling"):
        derive(ev)
    ev = {**_ev(), "rule_policy_net_value_annual_usd": 210_000.0}
    with pytest.raises(ValueError, match="handling"):
        derive(ev)


def test_derive_rejects_conflicting_evidence_keys():
    ev = {**_ev(), "incremental_recoverable_annual_usd": 9.9}
    with pytest.raises(ValueError, match="incremental_recoverable_annual_usd"):
        derive(ev)


def test_committed_evidence_renders_template_completely():
    values = load_values()
    assert values["incremental_recoverable_annual_usd"] == pytest.approx(
        values["recoverable_annual_usd"] - values["rule_recoverable_annual_usd_at_policy"])
    assert values["recoverable_annual_usd"] == pytest.approx(
        values["annual_lost_sales_usd"] * values["policy_model_lost_sales_caught_pct"]
        * values["action_rate_assumption_pct"])
    out = render((ROOT / "deck/template.md").read_text(), values)
    assert "{{" not in out and "}}" not in out


def test_fmt_negative_usd_and_per_day_loads():
    assert fmt("incremental_recoverable_annual_usd", -271_300.0) == "-$271K"
    assert fmt("x_usd", -1_234_567) == "-$1.2M"
    assert fmt("alerts_per_store_per_day_full", 48.97571428571428) == "49.0"
    assert fmt("policy_eval_model_alerts_per_store_per_day", 19.996) == "20.0"
    assert fmt("policy_alerts_per_year", 365_000) == "365,000"


def test_derive_shortfall_is_positive_magnitude_of_negative_incremental():
    ev = {**_ev(), "policy_rule_lost_sales_caught_pct": 0.5, "rule_recoverable_annual_usd_at_policy": 350_000.0,
          "rule_policy_net_value_annual_usd": 204_000.0}   # rule ahead at the policy's queue size
    out = derive(ev)
    assert out["incremental_recoverable_annual_usd"] == pytest.approx(-70_000.0)
    assert out["policy_shortfall_vs_rule_annual_usd"] == pytest.approx(70_000.0)


def test_committed_headline_claims_match_evidence():
    # Slide 1 calls AI and the simple rule a tie at equal queue and says a deeper simple-rule queue recovers more;
    # fail loudly if the evidence flips.
    values = load_values()
    slide1 = (ROOT / "deck/template.md").read_text().split("---")[2]
    assert "at parity with a simple days-of-cover rule" in slide1 and "tie within noise" in slide1
    assert abs(values["policy_model_lost_sales_caught_pct"] - values["policy_rule_lost_sales_caught_pct"]) < 0.02
    assert abs(values["model_lost_sales_caught_at_rule_volume_pct"] - values["rule_lost_sales_caught_pct"]) < 0.02
    assert "A deeper queue would recover more" in slide1 and values["todays_rule_minus_policy_annual_usd"] > 0
    assert values["policy_net_value_annual_usd"] > 0   # the headline's net-of-manager-time recovery is positive
    body = slide1.split("<p")[0].lower()   # method jargon only in the footnote line
    assert "tune days" not in body and "held-out" not in slide1.lower()


def test_fmt_integer_queue_size_renders_without_decimal():
    assert fmt("policy_alerts_per_store_per_day", 20) == "20"


def test_derive_policy_ranking_label_is_plain_english_and_unknown_rankings_fail():
    assert derive({**_ev(), "policy_ranking": "expected_shortfall_usd"})["policy_ranking_label"] == \
        "expected lost-sales dollars"
    with pytest.raises(KeyError):
        derive({**_ev(), "policy_ranking": "something_new"})


def test_committed_sensitivity_direction_matches_template_wording():
    values = load_values()
    template = (ROOT / "deck/template.md").read_text()
    if "the rule is ahead" in template:
        assert values["policy_all_rows_rule_lost_sales_caught_pct"] > values["policy_all_rows_model_lost_sales_caught_pct"]


def test_fmt_money_and_percent_for_keys_with_suffix_mid_name():
    assert fmt("rule_recoverable_annual_usd_at_policy", 3_448_701.59) == "$3.4M"
    assert fmt("x_usd_y", 82_933.0) == "$83K"
    assert fmt("x_pct_at_policy", 0.461) == "46.1%"
    assert fmt("usdx", 5) == "5"   # no false match without the underscore boundary


def test_derive_todays_rule_volume_value_and_manager_time():
    out = derive(_ev())
    # today's uncapped rule: flag rate x store-SKUs per store = 0.05 x 500 = 25 alerts/store/day
    assert out["rule_natural_alerts_per_store_per_day"] == pytest.approx(25.0)
    assert isinstance(out["rule_natural_alerts_per_store_per_day"], float)
    # recovers 1M x 0.5 x 0.7 = 350K gross; net of 25 x 50 x 365 x $2 = 912.5K handling
    assert out["todays_rule_net_value_annual_usd"] == pytest.approx(350_000.0 - 912_500.0)
    # policy (280K) vs today's uncapped rule (350K): the policy recovers 70K less gross
    assert out["todays_rule_minus_policy_annual_usd"] == pytest.approx(70_000.0)
    # net: today's rule (350K - 912.5K) minus the policy net (134K)
    assert out["todays_rule_net_minus_policy_net_annual_usd"] == pytest.approx(-562_500.0 - 134_000.0)
    # manager time: N (4) x ~2 minutes per alert
    assert out["policy_queue_share_of_skus_pct"] == pytest.approx(4 / 500)
    assert out["manager_minutes_per_store_per_day"] == 8 and isinstance(out["manager_minutes_per_store_per_day"], int)


def test_rendered_committed_deck_has_no_raw_long_decimals():
    out = render((ROOT / "deck/template.md").read_text(), load_values())
    assert not re.findall(r"\b\d{4,}\.\d+\b", out)
    committed = (ROOT / "deck/FreshMart_Stockout_Prevention.md").read_text()
    assert not re.findall(r"\b\d{4,}\.\d+\b", committed)
    assert committed == out and "{{" not in committed   # the committed deck is the current render


def test_slide1_headline_leads_with_outcome_against_no_queue_status_quo():
    # The status quo is weekly manual ordering with no alert queue; the simple rule is a baseline we built.
    headline = (ROOT / "deck/template.md").read_text().split("---")[2].strip().splitlines()[0]
    assert headline.startswith("# A governed daily replenishment queue would recover about {{recoverable_annual_usd}}")
    assert "{{policy_net_value_annual_usd}}" in headline and "no alert queue today" in headline
    assert not re.search(r"\b(matches|beats?|tune|held-out)\b", headline)
    assert not re.findall(r"\d", re.sub(r"\{\{\w+\}\}", "", headline))   # every number in the headline is a token


def test_simple_rule_is_never_called_todays_process():
    for path in ["deck/template.md", "README.md"]:
        text = (ROOT / path).read_text().lower()
        for phrase in ["today's rule", "today's process", "as it runs", "today's uncapped"]:
            assert phrase not in text, (path, phrase)


def test_derive_rule_natural_minutes_is_volume_times_handling_minutes_rounded():
    out = derive(_ev())   # 0.05 x 500 = 25 alerts/store/day x 2 minutes = 50
    assert out["rule_natural_minutes_per_store_per_day"] == 50
    assert isinstance(out["rule_natural_minutes_per_store_per_day"], int)
    assert fmt("rule_natural_minutes_per_store_per_day", 55) == "55"
    ev = {**_ev(), "rule_flag_rate_pct": 0.05512}   # 27.56 x 2 = 55.12 -> 55
    assert derive(ev)["rule_natural_minutes_per_store_per_day"] == 55


def test_readme_hand_typed_deeper_queue_numbers_match_derived_values():
    values = load_values()
    readme = (ROOT / "README.md").read_text()
    assert f"about {values['rule_natural_minutes_per_store_per_day']} minutes" in readme
    assert f"{values['rule_natural_alerts_per_store_per_day']:.1f} alerts per store per day" in readme
    assert "about 28" not in readme and "best simple rule" not in readme
