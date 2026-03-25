# Databricks notebook source
import sys
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, BooleanType

sys.path.insert(0, "/Volumes/jenn_ai_dev_kit_price_watch/raw/scripts")
from utils import scrape_price

spark = SparkSession.builder.getOrCreate()

CATALOG = "jenn_ai_dev_kit_price_watch"
SCHEMA = "raw"

# COMMAND ----------

# SET THIS before running:
url_to_add = "https://example.com/product"

if url_to_add == "https://example.com/product":
    raise ValueError("Set url_to_add to a real product URL before running this cell.")

existing = (
    spark.table(f"{CATALOG}.{SCHEMA}.watchlist")
    .filter(col("url") == url_to_add)
    .count()
)

if existing > 0:
    print(f"Already on watchlist: {url_to_add}")
else:
    product_name, price, currency = scrape_price(url_to_add)

    schema = StructType([
        StructField("url", StringType(), False),
        StructField("product_name", StringType(), True),
        StructField("initial_price", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("date_added", TimestampType(), True),
        StructField("is_active", BooleanType(), True),
    ])

    row = [{
        "url": url_to_add,
        "product_name": product_name,
        "initial_price": price,
        "currency": currency,
        "date_added": datetime.now(timezone.utc),
        "is_active": True,
    }]

    df = spark.createDataFrame(row, schema=schema)
    df.write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.watchlist")
    print(f"Added to watchlist: {product_name or url_to_add} @ {currency}{price}")

# COMMAND ----------

spark.table(f"{CATALOG}.{SCHEMA}.watchlist").filter("is_active = true").display()

# COMMAND ----------

# SET THIS before running:
url_to_remove = "https://example.com/product"

if url_to_remove == "https://example.com/product":
    raise ValueError("Set url_to_remove to a real product URL before running this cell.")

spark.sql(
    f"UPDATE {CATALOG}.{SCHEMA}.watchlist SET is_active = false WHERE url = :url",
    args={"url": url_to_remove},
)
print(f"Deactivated: {url_to_remove}")
