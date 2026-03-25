# Databricks notebook source
# SETUP REQUIRED BEFORE FIRST RUN:
# Create Databricks Secret scope and keys via CLI:
#   databricks secrets create-scope price-watch
#   databricks secrets put-secret price-watch smtp_host     --string-value "smtp.gmail.com"
#   databricks secrets put-secret price-watch smtp_port     --string-value "465"
#   databricks secrets put-secret price-watch smtp_user     --string-value "you@gmail.com"
#   databricks secrets put-secret price-watch smtp_password --string-value "<app-password>"
#   databricks secrets put-secret price-watch notify_email  --string-value "recipient@example.com"

%pip install requests beautifulsoup4 lxml

import sys
import math
import logging
import smtplib
import ssl
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timezone
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, row_number
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

sys.path.insert(0, "/Volumes/jenn_ai_dev_kit_price_watch/raw/scripts")
from utils import scrape_price

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("price_checker")

spark = SparkSession.builder.getOrCreate()

CATALOG = "jenn_ai_dev_kit_price_watch"
SCHEMA = "raw"


def send_email(subject, body):
    """Send an email via SMTP using credentials from Databricks Secrets."""
    if "dbutils" not in dir():
        raise RuntimeError(
            "dbutils is not available. This script must be run inside a Databricks environment."
        )
    smtp_host = dbutils.secrets.get(scope="price-watch", key="smtp_host")
    smtp_port = int(dbutils.secrets.get(scope="price-watch", key="smtp_port"))
    smtp_user = dbutils.secrets.get(scope="price-watch", key="smtp_user")
    smtp_password = dbutils.secrets.get(scope="price-watch", key="smtp_password")
    notify_email = dbutils.secrets.get(scope="price-watch", key="notify_email")

    msg = MIMEMultipart()
    msg["From"] = smtp_user
    msg["To"] = notify_email
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "plain"))

    context = ssl.create_default_context()
    if smtp_port == 465:
        with smtplib.SMTP_SSL(smtp_host, smtp_port, context=context) as server:
            server.login(smtp_user, smtp_password)
            server.sendmail(smtp_user, notify_email, msg.as_string())
    else:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls(context=context)
            server.login(smtp_user, smtp_password)
            server.sendmail(smtp_user, notify_email, msg.as_string())


def send_notification(subject, body):
    """Send a notification for a price drop event."""
    send_email(subject, body)
    # Future: add Twilio WhatsApp here


# --- Main ---

log.info("Starting price check...")

watchlist = spark.sql(
    f"SELECT * FROM {CATALOG}.{SCHEMA}.watchlist WHERE is_active = true"
).collect()

log.info(f"Checking {len(watchlist)} active URLs...")

# Pre-fetch last known price for every URL in a single query
window = Window.partitionBy("url").orderBy(col("checked_at").desc())
last_prices = {
    r.url: r.price
    for r in (
        spark.table(f"{CATALOG}.{SCHEMA}.price_history")
        .withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .select("url", "price")
        .collect()
    )
}

history_schema = StructType([
    StructField("url", StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("checked_at", TimestampType(), True),
    StructField("previous_price", DoubleType(), True),
    StructField("price_change", DoubleType(), True),
])

total_checked = 0
total_changed = 0
total_errors = 0

for row in watchlist:
    url = row.url
    total_checked += 1

    # Get last known price from pre-fetched dict; fall back to initial_price
    last_price = last_prices.get(url, row.initial_price)

    if last_price is None:
        log.warning(f"SKIP {url}: no baseline price available (initial_price not set and no history)")
        total_errors += 1
        continue

    # Scrape current price
    try:
        product_name, current_price, currency = scrape_price(url)
    except Exception as e:
        log.error(f"Error scraping {url}: {e}")
        total_errors += 1
        continue

    # No change — skip (use isclose to guard against float round-trip drift)
    if math.isclose(current_price, last_price, rel_tol=1e-9):
        log.info(f"No change: {url} @ {currency}{current_price}")
        continue

    # Price changed — append to history
    price_change = current_price - last_price
    now = datetime.now(timezone.utc)

    history_row = [{
        "url": url,
        "product_name": product_name or row.product_name,
        "price": current_price,
        "currency": currency or row.currency,
        "checked_at": now,
        "previous_price": last_price,
        "price_change": price_change,
    }]

    df = spark.createDataFrame(history_row, schema=history_schema)
    df.write.mode("append").saveAsTable(f"{CATALOG}.{SCHEMA}.price_history")
    total_changed += 1

    display_name = product_name or row.product_name or url
    direction = "dropped" if price_change < 0 else "increased"
    log.info(f"Price {direction}: {display_name} {last_price} → {current_price} ({price_change:+.2f})")

    # Notify only on price drops
    if price_change < 0:
        savings = abs(price_change)
        savings_pct = (savings / last_price) * 100 if last_price != 0 else 0
        subject = f"Price drop: {display_name}"
        body = (
            f"Good news! The price dropped for:\n\n"
            f"  Product : {display_name}\n"
            f"  Old price: {row.currency or currency}{last_price:.2f}\n"
            f"  New price: {row.currency or currency}{current_price:.2f}\n"
            f"  Savings  : {row.currency or currency}{savings:.2f} ({savings_pct:.1f}% off)\n\n"
            f"  URL: {url}\n"
        )
        try:
            send_notification(subject, body)
            log.info(f"Notification sent for {display_name}")
        except Exception as e:
            log.warning(f"Could not send notification for {display_name}: {e}")

log.info(f"Done. Checked: {total_checked} | Changed: {total_changed} | Errors: {total_errors}")
