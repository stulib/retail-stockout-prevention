---
marp: true
theme: default
paginate: true
style: |
  section { font-size: 25px; }
  h1 { font-size: 40px; }
  table { font-size: 22px; }
  footer, .note { font-size: 17px; color: #555; }
---

# A governed daily replenishment queue would recover about {{recoverable_annual_usd}} a year in lost sales (about {{policy_net_value_annual_usd}} net of manager time) — FreshMart has no alert queue today
### FreshMart: predicting and preventing stockouts across {{stores}} stores and {{skus}} SKUs

- **What it is:** every store gets its top **{{policy_alerts_per_store_per_day}} ranked, explained alerts a day**, about **{{manager_minutes_per_store_per_day}} minutes** of manager time. Today ordering is weekly and manual, gaps are found on the shelf walk, and an estimated **{{annual_lost_sales_usd}} a year** is lost (OSA {{osa_baseline_pct}})
- **AI ranking is at parity with a simple days-of-cover rule:** at the same queue size, AI flagged {{policy_model_lost_sales_caught_pct}} of lost-sales dollars a full supplier lead time ahead vs {{policy_rule_lost_sales_caught_pct}} for a simple-rule ranking (reorder when days of cover < lead time), a tie within noise (+{{incremental_recoverable_annual_usd}}/yr). The value comes from the governed queue and the platform (Lakeflow, Unity Catalog, Lakebase, Genie, a Databricks App), not from the forecast beating a rule
- **A deeper queue would recover more, at a cost:** the simple rule's natural volume, about {{rule_natural_alerts_per_store_per_day}} alerts per store per day, would recover about **{{full_queue_rule_recoverable_annual_usd}}/yr** but costs about {{rule_natural_minutes_per_store_per_day}} minutes per store per day for only {{todays_rule_net_minus_policy_net_annual_usd}} more net. The pilot tests queue depth
- **Key assumptions:** managers act on {{action_rate_assumption_pct}} of alerts, acting on an alert prevents that episode's lost sales, and handling costs {{handling_cost_per_alert_usd}} per alert (about 2 minutes)

<p class="note">Method: ranking and queue size chosen from a fixed grid on the first {{tune_days}} backtest days, results measured on the next {{eval_days}} days. The simple-rule baseline is a comparator built for this prototype, not FreshMart's current process. Synthetic data; every number comes from the committed run evidence.</p>

---

# The problem: shelves go empty before anyone knows

- Weekly manual ordering ignores promotions, heat waves and late suppliers
- **{{stockout_rate_pct}}** of store-SKU-days end with zero stock; the gap is found on the shelf walk, too late to fix
- Estimated lost sales: **{{baseline_lost_sales_usd}}** in {{days_of_history}} days of history, about **{{annual_lost_sales_usd}}** a year
- There is no alert queue today. Even a simple-rule baseline (reorder when days of cover < lead time), built here as a comparator, would catch **{{rule_recall_pct}}** of stockouts in time
- POS, inventory, supplier and promotion data sit in separate systems

---

# What each leader gets

| | COO / VP Supply Chain (exec sponsor) | Director of Store Ops (domain owner) |
|---|---|---|
| KPIs | Lost sales $, on-shelf availability | Stockouts caught in time, forecast accuracy, alert-to-action time |
| Today (weekly manual ordering, no alert queue) | {{annual_lost_sales_usd}}/yr lost, $0 of it recovered by a queue; OSA {{osa_baseline_pct}} | Gaps found on the shelf walk, too late to fix |
| With this ({{policy_alerts_per_store_per_day}} alerts/store/day) | About {{recoverable_annual_usd}}/yr recovered ({{policy_net_value_annual_usd}} net of handling); OSA about {{osa_projected_pct}}. AI ranking ties a simple-rule ranking at the same queue ({{rule_recoverable_annual_usd_at_policy}}/yr, AI +{{incremental_recoverable_annual_usd}}); a deeper simple-rule queue (about {{rule_natural_alerts_per_store_per_day}}/store/day) would recover {{full_queue_rule_recoverable_annual_usd}}/yr | Forecast error {{wape_improvement_pct}} lower; one ranked, explained queue per store; {{policy_alerts_per_store_per_day}} alerts a day, about {{manager_minutes_per_store_per_day}} minutes per store |

---

# One platform, one data journey

1. **Lakeflow:** POS, inventory, shipment, promotion and weather files ingested incrementally, with data-quality rules that drop bad rows and track the counts
2. **Unity Catalog:** one governed copy; manager emails masked, a regional row filter on the risk table, lineage across ingest → silver → gold → features and the KPI views
3. **ML:** a demand forecast per store-SKU, tracked in MLflow and versioned in Unity Catalog
4. **GenAI:** a plain-English "why it is at risk and what to do" for every alert
5. **Lakebase:** a low-latency alert queue, with manager decisions written back
6. **Genie + Databricks App:** managers act in one screen and ask questions in plain English

---

# A store manager's morning (from the run's "today")

1. The model scores every store-SKU: **{{at_risk_today}}** are at risk of running out before the next delivery ({{at_risk_preventable_today}} of them still have stock, so can be prevented), and **{{already_out_today}}** store-SKUs are already empty today
2. **FreshMart Replenishment** shows **{{alerts_today}}** preventable alerts: each store's top {{policy_alerts_per_store_per_day}} by {{policy_ranking_label}}
3. Each alert explains *why*: e.g. the West heat wave in the forecast lifts beverage demand ({{west_beverage_alerts_today}} West beverage alerts today)
4. **Approve**, **adjust** or **dismiss** the suggested order; the decision is saved instantly
5. Ask Genie: *"Which West stores are at risk of running out of beverages this week?"*
6. HQ tracks actioned %, time to action and revenue protected in the same lakehouse

---

# Proof 1: a third less forecast error; at workable alert volumes, a tie with the simple rule

- Forecast error (WAPE) on the 28 days after the training cutoff ({{cutoff_date}}): **{{wape_model}}** vs **{{wape_baseline}}** for seasonal-naive ("same day last week"), **{{wape_improvement_pct}} less error**
- Alerts: threshold tuned on {{tune_days}} days, then scored on the next {{eval_days}} held-out days (ending {{max_date}})

| Share of store-SKUs flagged | AI model: lost sales flagged in time | Simple-rule baseline: lost sales flagged in time |
|---|---|---|
| 5% | {{curve_model_at_5_pct}} | {{curve_rule_at_5_pct}} |
| 10% | **{{curve_model_at_10_pct}}** | {{curve_rule_at_10_pct}} |
| 15% | **{{curve_model_at_15_pct}}** | {{curve_rule_at_15_pct}} |

- At a 5% flag rate the two are roughly tied. The model pulls ahead only at 10% and above, queues far larger than a store can work each day ({{policy_alerts_per_store_per_day}} alerts is {{policy_queue_share_of_skus_pct}} of a store's SKUs)

---

# Proof 2: the trade-off at the chosen operating point

| Held-out {{eval_days}} days | Simple-rule baseline | AI alerts |
|---|---|---|
| Share of store-SKUs flagged | {{rule_flag_rate_pct}} | {{model_flag_rate_pct}} |
| Precision (alerts that were real) | **{{rule_precision_pct}}** | {{alert_precision_pct}} |
| Recall (stockouts caught a lead time ahead) | {{rule_recall_pct}} | **{{alert_recall_pct}}** |
| Lost-sales $ flagged in time, full threshold queue | {{rule_lost_sales_caught_pct}} | **{{lost_sales_caught_pct}}** |
| Lost-sales $ flagged in time, chosen policy ({{policy_alerts_per_store_per_day}}/store/day each) | {{policy_rule_lost_sales_caught_pct}} | {{policy_model_lost_sales_caught_pct}} (tie) |

- The full threshold queue is about {{alerts_per_store_per_day_full}} alerts per store per day; the app shows {{policy_alerts_per_store_per_day}}
- In the full queue the model trades precision for coverage. Cut to the rule's volume it catches {{model_lost_sales_caught_at_rule_volume_pct}} (a tie); the rule widened to the model's volume catches {{rule_lost_sales_caught_at_model_volume_pct}}
- At the chosen queue size the model's "{{policy_ranking_label}} first" ranking and the simple-rule baseline's ranking (rule-flagged rows first, then fewest days of cover on last week's sales) are a tie within noise; ranking over every in-stock row, the rule is ahead ({{policy_all_rows_rule_lost_sales_caught_pct}} vs {{policy_all_rows_model_lost_sales_caught_pct}}). Selection and eval grids: `evidence/policy_selection.md`

---

# Trust and governance built in

- Store-manager emails are tagged as PII and masked unless the user is a supply-chain admin
- **Row filter:** on the risk table (`gold.stockout_risk`), a regional manager sees only their region in SQL and Genie. In this prototype the alert, daily and KPI tables are not filtered, and the Lakebase serving copy carries no Unity Catalog policy; extending the filter to them is a pilot task
- Lineage in Unity Catalog across ingest → silver → gold → features and the KPI views. It breaks where notebooks write pandas results (forecast and risk tables) and where manager actions are copied from Lakebase Postgres into Delta
- Every forecast version, its metrics and the champion alias are tracked in MLflow and Unity Catalog
- The app runs as its own service principal, with read access to alerts and append-only access to actions

---

# The impact math (assumptions stated)

- Lost sales = estimated unmet demand × price on empty days: **{{baseline_lost_sales_usd}}** over {{days_of_history}} days, annualised to **{{annual_lost_sales_usd}}** (conservative: {{lost_sales_estimate_vs_truth_pct}} of synthetic ground truth)
- **Assumed:** acting on an alert prevents that episode's lost sales, and managers act on {{action_rate_assumption_pct}} of alerts in every queue. The pilot measures both.
- **Policy selection:** 4 rankings (with and without the risk threshold) x per-store queue sizes 4, 8, 12, 20, fixed in advance. Value = annual lost sales x share caught x action rate - alerts x {{handling_cost_per_alert_usd}} (**assumed**: about 2 minutes of manager time per alert). The best value on the {{tune_days}} tune days was chosen ({{policy_ranking_label}}, {{policy_alerts_per_store_per_day}}/store/day, {{policy_tune_lost_sales_caught_pct}} caught on tune days); headline = that policy on the {{eval_days}} held-out days. The simple-rule baseline (rule-flagged rows first, then fewest days of cover on last week's sales) gets the same per-store queue, so they are compared at equal volume. Every size was charged N alerts per store per day, including threshold variants that issue fewer (disclosed in the evidence; not re-selected)

| Queue | Alerts / store / day | Recoverable / yr | Net of handling / yr | Note |
|---|---|---|---|---|
| No alert queue (today: weekly manual ordering) | none | $0 of {{annual_lost_sales_usd}} lost | $0 | status quo |
| **Chosen policy: AI ranking ({{policy_ranking_label}})** | {{policy_alerts_per_store_per_day}} | **{{recoverable_annual_usd}}** | **{{policy_net_value_annual_usd}}** | handling {{policy_handling_cost_annual_usd}}/yr |
| Simple-rule ranking, same queue | {{policy_alerts_per_store_per_day}} | {{rule_recoverable_annual_usd_at_policy}} | {{rule_policy_net_value_annual_usd}} | AI +{{incremental_recoverable_annual_usd}} gross and net: a tie within noise |
| Deeper simple-rule queue (its natural volume) | {{rule_natural_alerts_per_store_per_day}} | {{full_queue_rule_recoverable_annual_usd}} | {{todays_rule_net_value_annual_usd}} | {{todays_rule_minus_policy_annual_usd}} more than the chosen policy (net {{todays_rule_net_minus_policy_net_annual_usd}} more); the pilot tests this depth |
| Full threshold queue (secondary, not workable) | {{alerts_per_store_per_day_full}} | {{full_queue_recoverable_annual_usd}} | not computed | simple rule widened to the same volume: {{full_queue_rule_widened_recoverable_annual_usd}}, so AI +{{full_queue_incremental_equal_volume_annual_usd}} |

- The chosen size is the largest in the grid, so a bigger queue might score higher still; it was not tested, to keep the grid fixed. The full queue would recover more, but at about {{alerts_per_store_per_day_full}} alerts per store per day and {{alert_precision_pct}} precision it is not a queue managers can work; the simple-rule baseline at its natural volume recovers {{full_queue_rule_recoverable_annual_usd}} at about {{rule_natural_alerts_per_store_per_day}} alerts per store per day
- OSA {{osa_baseline_pct}} → about {{osa_projected_pct}} for the chosen policy is an approximation (day-count stockout rate scaled by a dollar-weighted catch rate). Not counted: lower safety stock, less fresh waste, retained shoppers.

---

# Rollout plan

| Phase | Scope | Weeks | Exit criteria |
|---|---|---|---|
| Matched-store pilot | Pilot stores, Beverages + Dairy, run the daily queue: AI vs simple-rule ranking in matched stores, each at two queue depths ({{policy_alerts_per_store_per_day}} and about {{rule_natural_alerts_per_store_per_day}} alerts/store/day) | 6 | Measured action rate ({{action_rate_assumption_pct}} assumed), minutes per alert, lost-sales reduction vs prior year and between arms |
| Improve the forecast | Weather and promotion features, re-scored on days not used so far | in parallel | The AI ranking clearly beats the simple-rule ranking at equal queue size |
| Region | West region, all categories | 8 | Lost sales down vs prior year; manager feedback |
| Chain | All {{stores}} stores | 12 | Auto-orders for approved high-confidence alerts |

---

# Asks

1. **Exec sponsor:** fund a 6-week pilot of the daily replenishment queue: AI vs simple-rule ranking in matched stores, at {{policy_alerts_per_store_per_day}} and about {{rule_natural_alerts_per_store_per_day}} alerts per store per day; name a Store Ops lead
2. **Store Ops:** commit {{policy_alerts_per_store_per_day}} alerts × about 2 minutes ≈ **{{manager_minutes_per_store_per_day}} minutes per store per day** (more in the deeper-queue stores), nominate pilot store managers, and agree on the store matching
3. **Data science:** keep improving the forecast (weather and promotion features) until the AI ranking clearly beats the simple-rule ranking at equal queue size
4. **IT:** connect production POS and inventory feeds to Lakeflow
5. Review the pilot together in its final week (action rate, minutes per alert, lost-sales reduction by ranking and queue depth) and decide on the West region
