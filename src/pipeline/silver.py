"""Silver: typed, deduplicated, quality-checked records."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("freshmart.catalog", "freshmart")  # noqa: F821
B = f"{CATALOG}.bronze"
S = f"{CATALOG}.silver"


def _read(name):
    return spark.read.table(f"{B}.{name}")  # noqa: F821


@dp.materialized_view(name=f"{S}.stores", comment="Store master: region, size, manager contact")
@dp.expect_or_drop("store_id_present", "store_id IS NOT NULL")
def stores():
    return _read("stores").select("store_id", "store_name", "region", F.col("sq_ft").cast("int"),
                                  "store_manager_email").dropDuplicates(["store_id"])


@dp.materialized_view(name=f"{S}.products", comment="Product master: category, case pack, cost, price, supplier lead time")
@dp.expect_or_drop("sku_present", "sku IS NOT NULL")
def products():
    return _read("products").select(
        "sku", "product_name", "category", F.col("case_pack").cast("int"), F.col("unit_cost").cast("double"),
        F.col("unit_price").cast("double"), F.col("lead_time_days").cast("int")).dropDuplicates(["sku"])


@dp.materialized_view(name=f"{S}.pos_sales", comment="Daily POS sales per store and SKU; invalid rows dropped by expectations")
@dp.expect_or_drop("sku_not_null", "sku IS NOT NULL")
@dp.expect_or_drop("non_negative_units", "units_sold >= 0")
@dp.expect_or_drop("known_store", "store_known")
@dp.expect("plausible_price", "unit_price BETWEEN 0.05 AND 100")
def pos_sales():
    known = spark.read.table(f"{S}.stores").select("store_id").withColumn("store_known", F.lit(True))  # noqa: F821
    return (_read("pos_sales")
            .select(F.to_date("sale_date").alias("sale_date"), "store_id", "sku",
                    F.col("units_sold").cast("int"), F.col("unit_price").cast("double"),
                    F.col("promo_flag").cast("int"))
            .join(known, "store_id", "left")
            .withColumn("store_known", F.coalesce("store_known", F.lit(False))))


@dp.materialized_view(name=f"{S}.inventory", comment="End-of-day on-hand and on-order per store and SKU; resent files deduplicated")
@dp.expect_or_drop("non_negative_on_hand", "on_hand_eod >= 0")
def inventory():
    return (_read("inventory")
            .select(F.to_date("snapshot_date").alias("snapshot_date"), "store_id", "sku",
                    F.col("on_hand_eod").cast("int"), F.col("on_order").cast("int"))
            .dropDuplicates(["snapshot_date", "store_id", "sku"]))


@dp.materialized_view(name=f"{S}.shipments", comment="Supplier purchase-order lines with promised vs actual delivery")
@dp.expect_or_drop("positive_qty", "qty > 0")
def shipments():
    return _read("shipments").select(
        "po_id", "store_id", "sku", F.to_date("order_date").alias("order_date"),
        F.to_date("promised_date").alias("promised_date"), F.to_date("actual_date").alias("actual_date"),
        F.col("qty").cast("int")).dropDuplicates(["po_id"])


@dp.materialized_view(name=f"{S}.promotions", comment="Promotion calendar by SKU and region")
def promotions():
    return _read("promotions").select(
        "promo_id", "sku", "region", F.to_date("start_date").alias("start_date"),
        F.to_date("end_date").alias("end_date"), F.col("discount_pct").cast("double"))


@dp.materialized_view(name=f"{S}.weather", comment="Daily max temperature by region, including a 7-day forecast")
def weather():
    return _read("weather").select(F.to_date("weather_date").alias("weather_date"), "region",
                                   F.col("max_temp_f").cast("double"))
