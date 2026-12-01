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

# A governed daily replenishment queue would recover about $3.5M a year in lost sales (about $2.8M net of manager time) — FreshMart has no alert queue today
### FreshMart: predicting and preventing stockouts across 50 stores and 500 SKUs

- **What it is:** every store gets its top **20 ranked, explained alerts a day**, about **40 minutes** of manager time. Today ordering is weekly and manual, gaps are found on the shelf walk, and an estimated **$10.7M a year** is lost (OSA 91.9%)
- **AI ranking is at parity with a simple days-of-cover rule:** at the same queue size, AI flagged 47.2% of lost-sales dollars a full supplier lead time ahead vs 46.1% for a simple-rule ranking (reorder when days of cover < lead time), a tie within noise (+$83K/yr). The value comes from the governed queue and the platform (Lakeflow, Unity Catalog, Lakebase, Genie, a Databricks App), not from the forecast beating a rule
- **A deeper queue would recover more, at a cost:** the simple rule's natural volume, about 27.6 alerts per store per day, would recover about **$4.0M/yr** but costs about 55 minutes per store per day for only $180K more net. The pilot tests queue depth
- **Key assumptions:** managers act on 70.0% of alerts, acting on an alert prevents that episode's lost sales, and handling costs $2 per alert (about 2 minutes)

<p class="note">Method: ranking and queue size chosen from a fixed grid on the first 14 backtest days, results measured on the next 14 days. The simple-rule baseline is a comparator built for this prototype, not FreshMart's current process. Synthetic data; every number comes from the committed run evidence.</p>

---

# The problem: shelves go empty before anyone knows

- Weekly manual ordering ignores promotions, heat waves and late suppliers
- **8.1%** of store-SKU-days end with zero stock; the gap is found on the shelf walk, too late to fix
- Estimated lost sales: **$5.3M** in 180 days of history, about **$10.7M** a year
- There is no alert queue today. Even a simple-rule baseline (reorder when days of cover < lead time), built here as a comparator, would catch **38.3%** of stockouts in time
- POS, inventory, supplier and promotion data sit in separate systems

---

# What each leader gets

| | COO / VP Supply Chain (exec sponsor) | Director of Store Ops (domain owner) |
|---|---|---|
| KPIs | Lost sales $, on-shelf availability | Stockouts caught in time, forecast accuracy, alert-to-action time |
| Today (weekly manual ordering, no alert queue) | $10.7M/yr lost, $0 of it recovered by a queue; OSA 91.9% | Gaps found on the shelf walk, too late to fix |
| With this (20 alerts/store/day) | About $3.5M/yr recovered ($2.8M net of handling); OSA about 94.6%. AI ranking ties a simple-rule ranking at the same queue ($3.4M/yr, AI +$83K); a deeper simple-rule queue (about 27.6/store/day) would recover $4.0M/yr | Forecast error 34.3% lower; one ranked, explained queue per store; 20 alerts a day, about 40 minutes per store |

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

1. The model scores every store-SKU: **2,537** are at risk of running out before the next delivery (2,090 of them still have stock, so can be prevented), and **1,776** store-SKUs are already empty today
2. **FreshMart Replenishment** shows **1,000** preventable alerts: each store's top 20 by expected lost-sales dollars
3. Each alert explains *why*: e.g. the West heat wave in the forecast lifts beverage demand (101 West beverage alerts today)
4. **Approve**, **adjust** or **dismiss** the suggested order; the decision is saved instantly
5. Ask Genie: *"Which West stores are at risk of running out of beverages this week?"*
6. HQ tracks actioned %, time to action and revenue protected in the same lakehouse

---

# Proof 1: a third less forecast error; at workable alert volumes, a tie with the simple rule

- Forecast error (WAPE) on the 28 days after the training cutoff (2026-07-02): **0.33** vs **0.51** for seasonal-naive ("same day last week"), **34.3% less error**
- Alerts: threshold tuned on 14 days, then scored on the next 14 held-out days (ending 2026-07-30)

| Share of store-SKUs flagged | AI model: lost sales flagged in time | Simple-rule baseline: lost sales flagged in time |
|---|---|---|
| 5% | 49.5% | 48.7% |
| 10% | **78.6%** | 62.2% |
| 15% | **87.9%** | 69.8% |

- At a 5% flag rate the two are roughly tied. The model pulls ahead only at 10% and above, queues far larger than a store can work each day (20 alerts is 4.0% of a store's SKUs)

---

# Proof 2: the trade-off at the chosen operating point

| Held-out 14 days | Simple-rule baseline | AI alerts |
|---|---|---|
| Share of store-SKUs flagged | 5.5% | 9.8% |
| Precision (alerts that were real) | **72.3%** | 55.0% |
| Recall (stockouts caught a lead time ahead) | 38.3% | **51.8%** |
| Lost-sales $ flagged in time, full threshold queue | 53.3% | **78.3%** |
| Lost-sales $ flagged in time, chosen policy (20/store/day each) | 46.1% | 47.2% (tie) |

- The full threshold queue is about 49.0 alerts per store per day; the app shows 20
- In the full queue the model trades precision for coverage. Cut to the rule's volume it catches 53.7% (a tie); the rule widened to the model's volume catches 61.6%
- At the chosen queue size the model's "expected lost-sales dollars first" ranking and the simple-rule baseline's ranking (rule-flagged rows first, then fewest days of cover on last week's sales) are a tie within noise; ranking over every in-stock row, the rule is ahead (45.2% vs 43.4%). Selection and eval grids: `evidence/policy_selection.md`

---

# Trust and governance built in

- Store-manager emails are tagged as PII and masked unless the user is a supply-chain admin
- **Row filter:** on the risk table (`gold.stockout_risk`), a regional manager sees only their region in SQL and Genie. In this prototype the alert, daily and KPI tables are not filtered, and the Lakebase serving copy carries no Unity Catalog policy; extending the filter to them is a pilot task
- Lineage in Unity Catalog across ingest → silver → gold → features and the KPI views. It breaks where notebooks write pandas results (forecast and risk tables) and where manager actions are copied from Lakebase Postgres into Delta
- Every forecast version, its metrics and the champion alias are tracked in MLflow and Unity Catalog
- The app runs as its own service principal, with read access to alerts and append-only access to actions

---

# The impact math (assumptions stated)

- Lost sales = estimated unmet demand × price on empty days: **$5.3M** over 180 days, annualised to **$10.7M** (conservative: 92.7% of synthetic ground truth)
- **Assumed:** acting on an alert prevents that episode's lost sales, and managers act on 70.0% of alerts in every queue. The pilot measures both.
- **Policy selection:** 4 rankings (with and without the risk threshold) x per-store queue sizes 4, 8, 12, 20, fixed in advance. Value = annual lost sales x share caught x action rate - alerts x $2 (**assumed**: about 2 minutes of manager time per alert). The best value on the 14 tune days was chosen (expected lost-sales dollars, 20/store/day, 43.2% caught on tune days); headline = that policy on the 14 held-out days. The simple-rule baseline (rule-flagged rows first, then fewest days of cover on last week's sales) gets the same per-store queue, so they are compared at equal volume. Every size was charged N alerts per store per day, including threshold variants that issue fewer (disclosed in the evidence; not re-selected)

| Queue | Alerts / store / day | Recoverable / yr | Net of handling / yr | Note |
|---|---|---|---|---|
| No alert queue (today: weekly manual ordering) | none | $0 of $10.7M lost | $0 | status quo |
| **Chosen policy: AI ranking (expected lost-sales dollars)** | 20 | **$3.5M** | **$2.8M** | handling $730K/yr |
| Simple-rule ranking, same queue | 20 | $3.4M | $2.7M | AI +$83K gross and net: a tie within noise |
| Deeper simple-rule queue (its natural volume) | 27.6 | $4.0M | $3.0M | $456K more than the chosen policy (net $180K more); the pilot tests this depth |
| Full threshold queue (secondary, not workable) | 49.0 | $5.9M | not computed | simple rule widened to the same volume: $4.6M, so AI +$1.2M |

- The chosen size is the largest in the grid, so a bigger queue might score higher still; it was not tested, to keep the grid fixed. The full queue would recover more, but at about 49.0 alerts per store per day and 55.0% precision it is not a queue managers can work; the simple-rule baseline at its natural volume recovers $4.0M at about 27.6 alerts per store per day
- OSA 91.9% → about 94.6% for the chosen policy is an approximation (day-count stockout rate scaled by a dollar-weighted catch rate). Not counted: lower safety stock, less fresh waste, retained shoppers.

---

# Rollout plan

| Phase | Scope | Weeks | Exit criteria |
|---|---|---|---|
| Matched-store pilot | Pilot stores, Beverages + Dairy, run the daily queue: AI vs simple-rule ranking in matched stores, each at two queue depths (20 and about 27.6 alerts/store/day) | 6 | Measured action rate (70.0% assumed), minutes per alert, lost-sales reduction vs prior year and between arms |
| Improve the forecast | Weather and promotion features, re-scored on days not used so far | in parallel | The AI ranking clearly beats the simple-rule ranking at equal queue size |
| Region | West region, all categories | 8 | Lost sales down vs prior year; manager feedback |
| Chain | All 50 stores | 12 | Auto-orders for approved high-confidence alerts |

---

# Asks

1. **Exec sponsor:** fund a 6-week pilot of the daily replenishment queue: AI vs simple-rule ranking in matched stores, at 20 and about 27.6 alerts per store per day; name a Store Ops lead
2. **Store Ops:** commit 20 alerts × about 2 minutes ≈ **40 minutes per store per day** (more in the deeper-queue stores), nominate pilot store managers, and agree on the store matching
3. **Data science:** keep improving the forecast (weather and promotion features) until the AI ranking clearly beats the simple-rule ranking at equal queue size
4. **IT:** connect production POS and inventory feeds to Lakeflow
5. Review the pilot together in its final week (action rate, minutes per alert, lost-sales reduction by ranking and queue depth) and decide on the West region
