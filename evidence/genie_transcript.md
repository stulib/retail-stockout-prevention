# Genie benchmark transcript

Space: `FreshMart Replenishment` over:

- `<catalog>.gold.daily_store_sku`
- `<catalog>.gold.kpi_daily`
- `<catalog>.gold.stockout_risk`
- `<catalog>.gold.replenishment_alerts`
- `<catalog>.gold.store_directory`
- `<catalog>.gold.dim_products`
- `<catalog>.gold.alert_action_kpis`
- `<catalog>.gold.store_kpis_metrics`

Metric view `gold.store_kpis_metrics` created (YAML version 0.1) and added to the space.
Space instructions patched via `w.genie.update_space` after reviewing the first run.

## Q1. Which 10 stores had the highest estimated lost sales in the last 30 days?

**Genie:** The **10 stores with the highest estimated lost sales in the last 30 days** are shown below. The range runs from **$24,631.50** at the top to **$21,603.09** in 10th place, with the top two stores both above **$24,000**.

- **FreshMart #31** — **$24,631.50**
- **FreshMart #21** — **$24,396.43**
- **FreshMart #23** — **$23,170.53**
- **FreshMart #32** — **$23,071.69**
- **FreshMart #24** — **$22,563.70**

```sql
WITH `store_lost_sales` AS (
  SELECT
    `store_id`,
    `store_name`,
    SUM(`est_lost_sales`) AS `estimated_lost_sales`
  FROM `<catalog>`.`gold`.`kpi_daily`
  WHERE `sale_date` BETWEEN date_sub((SELECT MAX(`sale_date`) FROM `<catalog>`.`gold`.`kpi_daily`), 29)
    AND (SELECT MAX(`sale_date`) FROM `<catalog>`.`gold`.`kpi_daily`)
    AND `store_name` IS NOT NULL
    AND `store_id` IS NOT NULL
  GROUP BY `store_id`, `store_name`
), `ranked` AS (
  SELECT
    `store_id`,
    `store_name`,
    `estimated_lost_sales`,
    RANK() OVER (ORDER BY `estimated_lost_sales` DESC) AS `store_rank`
  FROM `store_lost_sales`
)
SELECT
  `store_id`,
  `store_name`,
  `estimated_lost_sales`
FROM `ranked`
WHERE `store_rank` <= 10
ORDER BY `estimated_lost_sales` DESC, `store_name` ASC
```

| store_id | store_name | estimated_lost_sales |
|---|---|---|
| S031 | FreshMart #31 | 24631.500000000004 |
| S021 | FreshMart #21 | 24396.430000000004 |
| S023 | FreshMart #23 | 23170.531666666673 |
| S032 | FreshMart #32 | 23071.694166666664 |
| S024 | FreshMart #24 | 22563.696666666667 |
| S013 | FreshMart #13 | 22261.636666666658 |
| S042 | FreshMart #42 | 21977.68 |
| S046 | FreshMart #46 | 21707.498333333337 |
| S025 | FreshMart #25 | 21700.47083333333 |
| S007 | FreshMart #7 | 21603.0925 |

## Q2. What was on-shelf availability by region over the last 7 days?

**Genie:** Over the last 7 days, on-shelf availability was highest in the **Midwest** at **92.50%** and lowest in the **West** at **91.24%**.

- **Midwest:** **92.50%**
- **Southeast:** **92.38%**
- **Northeast:** **91.87%**
- **West:** **91.24%**

Across all 4 regions shown, availability stayed within a narrow range of about **1.26 percentage points**, indicating fairly consistent performance by region.

```sql
SELECT
  `region`,
  SUM(`store_sku_days`) AS `store_sku_days`,
  SUM(`stockout_days`) AS `stockout_days`,
  1 - TRY_DIVIDE(SUM(`stockout_days`), SUM(`store_sku_days`)) AS `on_shelf_availability`
FROM `<catalog>`.`gold`.`kpi_daily`
WHERE `region` IS NOT NULL
  AND `sale_date` BETWEEN date_sub((SELECT MAX(`sale_date`) FROM `<catalog>`.`gold`.`daily_store_sku`), 6)
                      AND (SELECT MAX(`sale_date`) FROM `<catalog>`.`gold`.`daily_store_sku`)
GROUP BY `region`
ORDER BY `region` ASC
```

| region | store_sku_days | stockout_days | on_shelf_availability |
|---|---|---|---|
| Midwest | 41941 | 3146 | 0.9249898667175318 |
| Northeast | 45437 | 3694 | 0.9187006184387173 |
| Southeast | 45409 | 3458 | 0.9238476953907816 |
| West | 41941 | 3675 | 0.9123769104217829 |

## Q3. Which Beverages SKUs in the West region are most at risk of stocking out, and why might that be?

**Genie:** The highest-risk West region **Beverages** SKUs shown are concentrated among items with **risk scores near 1.0**, **no inbound within lead time**, and very low or zero on-hand inventory. Examples include:
- **P0233** at **FreshMart #12**: risk score **1.0**, **0** on hand, **0.0** days of cover, lead time **4** days, revenue at risk **$307.75**
- **P0373** at **FreshMart #16**: risk score **1.0**, **0** on hand, **0.0** days of cover, lead time **5** days, revenue at risk **$275.18**
- **P0459** at **FreshMart #32**: risk score **1.0**, **0** on hand, **0.0** days of cover, lead time **5** days, revenue at risk **$105.80**
- **P0395** at **FreshMart #12**: risk score **1.0**, **4** on hand, **0.28** days of cover, lead time **5** days, revenue at risk **$89.16**
- **P0274** at **FreshMart #8**: risk score **1.0**, **6** on hand, **0.55** days of cover, lead time **5** days, revenue at risk **$61.40**

```sql
WITH ranked_risk AS (
  SELECT
    stockout_risk.sku,
    stockout_risk.product_name,
    stockout_risk.store_id,
    stockout_risk.store_name,
    stockout_risk.region,
    stockout_risk.category,
    stockout_risk.risk_score,
    stockout_risk.days_of_cover,
    stockout_risk.lead_time_days,
    stockout_risk.inbound_within_lt,
    stockout_risk.forecast_daily,
    stockout_risk.avg_sales_last_7,
    stockout_risk.on_hand_eod,
    stockout_risk.suggested_order_qty,
    stockout_risk.revenue_at_risk,
    RANK() OVER (ORDER BY stockout_risk.risk_score DESC, stockout_risk.revenue_at_risk DESC) AS risk_rank
  FROM `<catalog>`.`gold`.`stockout_risk`
  WHERE stockout_risk.region = 'West'
    AND stockout_risk.category = 'Beverages'
    AND stockout_risk.at_risk = true
    AND stockout_risk.sku IS NOT NULL
    AND stockout_risk.product_name IS NOT NULL
    AND stockout_risk.risk_score IS NOT NULL
    AND stockout_risk.revenue_at_risk IS NOT NULL
)
SELECT
  ranked_risk.risk_rank,
  ranked_risk.sku,
  ranked_risk.product_name,
  ranked_risk.store_id,
  ranked_risk.store_name,
  ranked_risk.region,
  ranked_risk.category,
  ranked_risk.risk_score,
  ranked_risk.days_of_cover,
  ranked_risk.lead_time_days,
  ranked_risk.inbound_within_lt,
  ranked_risk.forecast_daily,
  ranked_risk.avg_sales_last_7,
  ranked_risk.on_hand_eod,
  ranked_risk.suggested_order_qty,
  ranked_risk.revenue_at_risk
FROM ranked_risk
ORDER BY ranked_risk.risk_rank ASC, ranked_risk.risk_score DESC, ranked_risk.revenue_at_risk DESC, ranked_risk.sku ASC, ranked_risk.store_id ASC
```

| risk_rank | sku | product_name | store_id | store_name | region | category | risk_score | days_of_cover | lead_time_days | inbound_within_lt | forecast_daily | avg_sales_last_7 | on_hand_eod | suggested_order_qty | revenue_at_risk |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | P0233 | Beverages item 0233 | S012 | FreshMart #12 | West | Beverages | 1.0 | 0.0 | 4 | 0 | 21.021461983962016 | 12.285714285714286 | 0 | 252 | 307.7542034452039 |
| 2 | P0373 | Beverages item 0373 | S016 | FreshMart #16 | West | Beverages | 1.0 | 0.0 | 5 | 0 | 17.038888695325706 | 5.285714285714286 | 0 | 240 | 275.17805242951016 |
| 3 | P0459 | Beverages item 0459 | S032 | FreshMart #32 | West | Beverages | 1.0 | 0.0 | 5 | 0 | 16.152688693017236 | 13.0 | 0 | 216 | 105.80011093926291 |
| 4 | P0395 | Beverages item 0395 | S012 | FreshMart #12 | West | Beverages | 0.9999999999999994 | 0.27552722199503793 | 5 | 0 | 14.517621783563868 | 12.571428571428571 | 4 | 192 | 89.16454159316514 |
| 5 | P0274 | Beverages item 0274 | S008 | FreshMart #8 | West | Beverages | 0.9999999999667206 | 0.5519803523530884 | 5 | 0 | 10.869952117719484 | 10.714285714285714 | 6 | 144 | 61.40419594751872 |
| 6 | P0004 | Beverages item 0004 | S024 | FreshMart #24 | West | Beverages | 0.999999999832542 | 0.0 | 4 | 0 | 9.956233096283222 | 0.8571428571428571 | 0 | 120 | 64.11814114006395 |
| 7 | P0070 | Beverages item 0070 | S012 | FreshMart #12 | West | Beverages | 0.9999999985912635 | 0.0 | 3 | 0 | 11.877659632125765 | 9.857142857142858 | 0 | 132 | 124.71542613732053 |
| 8 | P0279 | Beverages item 0279 | S008 | FreshMart #8 | West | Beverages | 0.9999999977721289 | 0.0 | 4 | 0 | 8.683079395987715 | 5.714285714285714 | 0 | 108 | 93.77725747666733 |
| 9 | P0055 | Beverages item 0055 | S008 | FreshMart #8 | West | Beverages | 0.9999999891056274 | 0.4013110036807305 | 5 | 0 | 7.475498983294011 | 5.857142857142857 | 3 | 108 | 48.81604278138747 |
| 10 | P0015 | Beverages item 0015 | S008 | FreshMart #8 | West | Beverages | 0.9999997438126192 | 0.18239088042530838 | 5 | 0 | 5.48273026407981 | 6.0 | 1 | 96 | 31.696381584478857 |

_165 more rows not shown_

## Q4. How much revenue is at risk across today's replenishment alerts, by category?

**Genie:** Today’s replenishment alerts show revenue at risk in **5 categories**, led by **Dry Goods** at **$4,312.07** and **Beverages** at **$3,380.94**. The full category breakdown is:
- **Dry Goods:** **$4,312.07**
- **Beverages:** **$3,380.94**
- **Household:** **$2,791.74**
- **Dairy:** **$2,555.21**
- **Fresh:** **$944.42**

Across these categories, revenue at risk ranges from **$944.42** to **$4,312.07**, with **Dry Goods** representing the highest exposure.

```sql
SELECT
  `category`,
  SUM(`revenue_at_risk`) AS `revenue_at_risk`
FROM `<catalog>`.`gold`.`replenishment_alerts`
WHERE `category` IS NOT NULL
  AND `as_of_date` = (SELECT MAX(`as_of_date`) FROM `<catalog>`.`gold`.`replenishment_alerts`)
GROUP BY `category`
ORDER BY `revenue_at_risk` DESC
```

| category | revenue_at_risk |
|---|---|
| Dry Goods | 4312.065350795129 |
| Beverages | 3380.943022468125 |
| Household | 2791.742798355423 |
| Dairy | 2555.2059385596294 |
| Fresh | 944.4184996239304 |

## Q5. How many alerts have store managers actioned, and what is the average minutes to action?

**Genie:** Store managers actioned **9 alerts**, and the average time to action was **206.76 minutes**. In this result set, the average is based on rows where both `actioned` and `minutes_to_action` were present.

```sql
SELECT SUM(`actioned`) AS `actioned_alerts`, AVG(`minutes_to_action`) AS `avg_minutes_to_action`
FROM `<catalog>`.`gold`.`alert_action_kpis`
WHERE `actioned` IS NOT NULL AND `minutes_to_action` IS NOT NULL
```

| actioned_alerts | avg_minutes_to_action |
|---|---|
| 9 | 206.7615740740741 |

## Q6. Do promotions increase the stockout rate? Compare stockout rate on promo vs non-promo days.

**Genie:** Yes. **Promo days** had a **21.68%** stockout rate versus **7.53%** on **non-promo days**, based on **37,153 stockout days out of 171,380** promo store-SKU-days compared with **325,296 out of 4,321,870** non-promo store-SKU-days. This means stockouts were about **2.9x higher** on promo days in the data shown.

```sql
SELECT CASE WHEN `promo_flag` = 1 THEN 'Promo' ELSE 'Non-promo' END AS `promo_status`, SUM(CASE WHEN `stockout_flag` = TRUE THEN 1 ELSE 0 END) AS `stockout_days`, COUNT(*) AS `store_sku_days`, try_divide(100.0 * SUM(CASE WHEN `stockout_flag` = TRUE THEN 1 ELSE 0 END),COUNT(*)) AS `stockout_rate_pct` FROM `<catalog>`.`gold`.`daily_store_sku` WHERE `promo_flag` IS NOT NULL AND `stockout_flag` IS NOT NULL GROUP BY CASE WHEN `promo_flag` = 1 THEN 'Promo' ELSE 'Non-promo' END ORDER BY `promo_status` ASC
```

| promo_status | stockout_days | store_sku_days | stockout_rate_pct |
|---|---|---|---|
| Non-promo | 325296 | 4321870 | 7.52674189644760 |
| Promo | 37153 | 171380 | 21.67872563893103 |
