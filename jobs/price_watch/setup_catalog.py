from pyspark.sql import SparkSession

# Safety guard: set to True only after confirming you are in the correct workspace.
CONFIRMED = False

if not CONFIRMED:
    raise RuntimeError(
        "Set CONFIRMED = True in this script after verifying you are in the correct workspace."
    )

spark = SparkSession.builder.getOrCreate()

current_user = spark.sql("SELECT current_user()").collect()[0][0]
print(f"Running as: {current_user}")
print("Setting up catalog: jenn_ai_dev_kit_price_watch...")

spark.sql("CREATE CATALOG IF NOT EXISTS jenn_ai_dev_kit_price_watch")
print("✓ Catalog created: jenn_ai_dev_kit_price_watch")

spark.sql("CREATE SCHEMA IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw")
print("✓ Schema created: jenn_ai_dev_kit_price_watch.raw")

spark.sql("CREATE VOLUME IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw.scripts")
print("✓ Volume created: jenn_ai_dev_kit_price_watch.raw.scripts")

spark.sql("""
    CREATE TABLE IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw.watchlist (
        url           STRING   NOT NULL,
        product_name  STRING,
        initial_price DOUBLE,
        currency      STRING,
        date_added    TIMESTAMP,
        is_active     BOOLEAN
    )
""")
print("✓ Table created: jenn_ai_dev_kit_price_watch.raw.watchlist")

spark.sql("""
    CREATE TABLE IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw.price_history (
        url            STRING NOT NULL,
        product_name   STRING,
        price          DOUBLE,
        currency       STRING,
        checked_at     TIMESTAMP,
        previous_price DOUBLE,
        price_change   DOUBLE
    )
""")
print("✓ Table created: jenn_ai_dev_kit_price_watch.raw.price_history")

# Optimize price_history for the expected query pattern: filter by url, sort by checked_at.
# Run this once now and periodically (e.g. monthly) as the table grows:
#   OPTIMIZE jenn_ai_dev_kit_price_watch.raw.price_history ZORDER BY (url, checked_at)
spark.sql(
    "OPTIMIZE jenn_ai_dev_kit_price_watch.raw.price_history ZORDER BY (url, checked_at)"
)
print("✓ price_history optimized with ZORDER BY (url, checked_at)")

print("\nSetup complete. All resources are visible in Unity Catalog Explorer under jenn_ai_dev_kit_price_watch.raw.")
