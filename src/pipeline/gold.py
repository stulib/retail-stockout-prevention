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
