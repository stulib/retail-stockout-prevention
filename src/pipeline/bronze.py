"""Bronze: Auto Loader ingestion of raw daily file drops from the landing volume."""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = spark.conf.get("freshmart.catalog", "freshmart")  # noqa: F821
LANDING = spark.conf.get("freshmart.landing_path")  # noqa: F821

FEEDS = {"pos_sales": "csv", "inventory": "json", "shipments": "csv", "promotions": "csv",
         "weather": "csv", "stores": "csv", "products": "csv"}


def _autoload(feed: str, fmt: str):
    reader = (spark.readStream.format("cloudFiles")  # noqa: F821
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.inferColumnTypes", "true"))
    if fmt == "csv":
        reader = reader.option("header", "true")
    return reader.load(f"{LANDING}/{feed}").select(
        "*", F.col("_metadata.file_path").alias("_ingest_file"), F.current_timestamp().alias("_ingest_ts"))


def _register(feed: str, fmt: str):
    @dp.table(name=f"{CATALOG}.bronze.{feed}",
              comment=f"Raw {feed} records ingested incrementally by Auto Loader from {LANDING}/{feed}")
    def _bronze():
        return _autoload(feed, fmt)


for _feed, _fmt in FEEDS.items():
    _register(_feed, _fmt)
