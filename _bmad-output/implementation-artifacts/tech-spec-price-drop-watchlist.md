---
title: 'Price-Drop Watchlist on Databricks'
slug: 'price-drop-watchlist'
created: '2026-03-23'
status: 'completed'
stepsCompleted: [1, 2, 3, 4]
tech_stack: ['Python 3.x', 'PySpark', 'Databricks Runtime', 'requests', 'beautifulsoup4', 'lxml', 'smtplib (stdlib)', 'Databricks Secrets', 'Unity Catalog Delta tables']
files_to_modify: ['.databricks-resources.json']
code_patterns: ['jobs/<feature>/<script>.py structure', 'SparkSession.builder.getOrCreate()', 'df.write.mode(append).saveAsTable(catalog.schema.table)', 'dbutils.secrets.get(scope, key) for credentials', 'Databricks notebook format with # COMMAND ----------']
test_patterns: ['No test framework in project - confirmed clean slate']
---

# Tech-Spec: Price-Drop Watchlist on Databricks

**Created:** 2026-03-23

## Overview

### Problem Statement

Users want to monitor product prices on e-commerce websites without manually checking them. There is no automated way to track when a price drops and get notified.

### Solution

Build a Databricks-hosted price-drop watchlist: a Unity Catalog-backed Delta table stores watched URLs with their initial prices, and a scheduled Databricks Job runs daily at 10am to scrape current prices, append changes to a history table, and send email notifications when a price drop is detected.

### Scope

**In Scope:**
- A Databricks notebook to add/manage watched URLs (manually executed)
- A `watchlist` Delta table storing URL, product name, initial price, date added
- A `price_history` Delta table storing append-only price change records
- A Python scraper using JSON-LD structured data (with BeautifulSoup HTML fallback)
- A Databricks Job scheduled daily at 10am to run the price-check script
- Email notification via SMTP when a price drop is detected
- Unity Catalog catalog: `jenn_ai_dev_kit_price_watch`, schema: `raw`

**Out of Scope:**
- WhatsApp/Twilio notifications (noted as future backlog)
- A Streamlit/Dash web UI for URL management
- Price *increase* alerts (only drops are notified)
- Authentication / multi-user support
- Historical price charting or dashboards

## Context for Development

### Codebase Patterns

- **Job structure**: `jobs/<feature>/<script>.py` — confirmed pattern from `jobs/swapi/`
- **Two script flavors**: plain `.py` for job scripts; Databricks notebook `.py` (with `# COMMAND ----------` cell separators) for interactive notebooks
- **SparkSession**: `SparkSession.builder.getOrCreate()` at top of every script
- **HTTP**: `requests.get(url, timeout=30)` with `.raise_for_status()`
- **Table writes**: `df.write.mode("append").saveAsTable("catalog.schema.table")`
- **Secrets**: `dbutils.secrets.get(scope="<scope>", key="<key>")` for credentials
- **Resource tracking**: `.databricks-resources.json` at project root tracks all created volumes and jobs — must be updated when new resources are created
- **No test framework**: Confirmed clean slate — no tests exist in the project

### Files to Reference

| File | Purpose |
| ---- | ------- |
| `jobs/swapi/fetch_characters_py.py` | Reference: requests + PySpark + UC table write pattern |
| `jobs/swapi/fetch_characters_notebook.py` | Reference: Databricks notebook format with cell separators |
| `.databricks-resources.json` | Resource tracker — add new volume + job entries here |

### Technical Decisions

- **Scraping strategy**: Parse `<script type="application/ld+json">` for schema.org `Product`/`Offer` with `price` field first; fall back to BeautifulSoup CSS heuristics (e.g. `[itemprop="price"]`, `.price`, `.product-price`)
- **Price parsing**: Strip currency symbols, commas; cast to `float`. Store raw string + float separately if needed
- **Notification**: `smtplib` (Python stdlib) + `email.mime` with SMTP credentials from Databricks Secrets scope `price-watch`
- **Table design**: `watchlist` is mutable (add/deactivate URLs); `price_history` is append-only — only append when price differs from last recorded price for that URL
- **Per-URL error handling**: Wrap each URL's scrape in try/except; log failures, continue to next URL — job must not fail entirely if one URL is unscrapable
- **Catalog**: `jenn_ai_dev_kit_price_watch` (new catalog to be created in setup script)
- **Schema**: `raw`
- **Volume**: `jenn_ai_dev_kit_price_watch.raw.scripts` (mirrors swapi pattern, for uploading job scripts)
- **Schedule**: Daily at 10:00am (workspace timezone)
- **Twilio/WhatsApp**: Out of scope — but `send_notification()` should be a standalone function so a second notifier can be added alongside email later

## Implementation Plan

### Tasks

- [x] **Task 1: Create catalog setup script**
  - File: `jobs/price_watch/setup_catalog.py` (new file, plain Python)
  - Action: Create a one-time setup script that runs the following SQL via `spark.sql()`:
    1. `CREATE CATALOG IF NOT EXISTS jenn_ai_dev_kit_price_watch`
    2. `CREATE SCHEMA IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw`
    3. `CREATE VOLUME IF NOT EXISTS jenn_ai_dev_kit_price_watch.raw.scripts`
    4. Create table `jenn_ai_dev_kit_price_watch.raw.watchlist` with schema:
       ```
       url           STRING   NOT NULL,
       product_name  STRING,
       initial_price DOUBLE,
       currency      STRING,
       date_added    TIMESTAMP,
       is_active     BOOLEAN
       ```
    5. Create table `jenn_ai_dev_kit_price_watch.raw.price_history` with schema:
       ```
       url            STRING     NOT NULL,
       product_name   STRING,
       price          DOUBLE,
       currency       STRING,
       checked_at     TIMESTAMP,
       previous_price DOUBLE,
       price_change   DOUBLE
       ```
       (`price_change` = `price - previous_price`; negative = drop, positive = increase, NULL for first entry)
  - Notes: Use `SparkSession.builder.getOrCreate()`. Print confirmation after each step. This script is run once manually, not as a scheduled job.

- [x] **Task 2: Create watchlist management notebook**
  - File: `jobs/price_watch/manage_watchlist.py` (new file, Databricks notebook format with `# COMMAND ----------`)
  - Action: Create a notebook with the following cells in order:
    - **Cell 1 — Imports & SparkSession:**
      ```python
      # Databricks notebook source
      import requests, json
      from datetime import datetime, timezone
      from bs4 import BeautifulSoup
      from pyspark.sql import SparkSession
      from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, BooleanType
      spark = SparkSession.builder.getOrCreate()
      CATALOG = "jenn_ai_dev_kit_price_watch"
      SCHEMA = "raw"
      ```
    - **Cell 2 — `scrape_price(url)` function:**
      Implement price scraping (same logic as Task 3 below). Returns `(product_name: str, price: float, currency: str)`. Raises `ValueError` if price cannot be found.
      - **JSON-LD path**: Find all `<script type="application/ld+json">` tags; parse JSON; look for `@type` of `Product` or `Offer`; extract `offers.price` or `price`; extract `name` for product name; extract `priceCurrency` for currency.
      - **Fallback path**: Use BeautifulSoup with `requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0"})`; try selectors in order: `[itemprop="price"]`, `.price`, `.product-price`, `.product__price`, `[class*="price"]`; take first non-empty text; strip `$`, `£`, `€`, `,`, whitespace; cast to float.
    - **Cell 3 — Add URL to watchlist:**
      ```python
      # SET THIS before running:
      url_to_add = "https://example.com/product"
      ```
      Logic: call `scrape_price(url_to_add)`, build a 1-row DataFrame with the watchlist schema, write with `mode("append")` to `jenn_ai_dev_kit_price_watch.raw.watchlist`, print confirmation with product name and price.
    - **Cell 4 — View active watchlist:**
      `spark.table("jenn_ai_dev_kit_price_watch.raw.watchlist").filter("is_active = true").display()`
    - **Cell 5 — Deactivate a URL:**
      ```python
      # SET THIS before running:
      url_to_remove = "https://example.com/product"
      ```
      Use `spark.sql(f"UPDATE jenn_ai_dev_kit_price_watch.raw.watchlist SET is_active = false WHERE url = '{url_to_remove}'")`; print confirmation.
  - Notes: Cell 3 uses `datetime.now(timezone.utc)` for `date_added`.

- [x] **Task 3: Create price checker job script**
  - File: `jobs/price_watch/price_checker.py` (new file, plain Python)
  - Action: Implement the daily price-check job with the following structure:
    - **Imports**: `requests`, `json`, `smtplib`, `email.mime.text.MIMEText`, `email.mime.multipart.MIMEMultipart`, `bs4.BeautifulSoup`, `datetime`, `pyspark.sql.SparkSession`, `pyspark.sql.functions` (col, lit, current_timestamp), `pyspark.sql.types.*`
    - **`scrape_price(url)`**: Identical implementation to Task 2 Cell 2. Returns `(product_name, price, currency)`.
    - **`send_email(subject, body)`**: Build SMTP email using:
      - `dbutils.secrets.get(scope="price-watch", key="smtp_host")` → SMTP host
      - `dbutils.secrets.get(scope="price-watch", key="smtp_port")` → port (cast to int)
      - `dbutils.secrets.get(scope="price-watch", key="smtp_user")` → sender address
      - `dbutils.secrets.get(scope="price-watch", key="smtp_password")` → app password
      - `dbutils.secrets.get(scope="price-watch", key="notify_email")` → recipient address
      - Use `smtplib.SMTP_SSL` or `SMTP` with `starttls()`. Send `MIMEMultipart` with plain-text body.
    - **`send_notification(subject, body)`**: Thin wrapper that calls `send_email(subject, body)`. Add a comment: `# Future: add Twilio WhatsApp here`.
    - **Main logic**:
      1. Read active watchlist: `spark.sql("SELECT * FROM jenn_ai_dev_kit_price_watch.raw.watchlist WHERE is_active = true").collect()`
      2. For each row, get last known price:
         ```sql
         SELECT price FROM jenn_ai_dev_kit_price_watch.raw.price_history
         WHERE url = '<url>' ORDER BY checked_at DESC LIMIT 1
         ```
         If no history rows exist, use `row.initial_price` as last known price.
      3. Call `scrape_price(url)` inside `try/except Exception as e`; on failure `print(f"ERROR scraping {url}: {e}")` and `continue`.
      4. Compare `current_price` vs `last_price`. If equal: `print(f"No change: {url}")` and `continue`.
      5. If changed: build a 1-row dict `{url, product_name, price: current_price, currency, checked_at: datetime.now(utc), previous_price: last_price, price_change: current_price - last_price}`. Append to `price_history`.
      6. If `price_change < 0` (drop): call `send_notification()` with subject `"Price drop: {product_name}"` and body containing product name, old price, new price, savings amount, savings %, and URL.
      7. Print summary at end: total checked, changed, errors.
  - Notes: Use `SparkSession.builder.getOrCreate()`. `dbutils` is available globally in Databricks Runtime — no import needed.

- [x] **Task 4: Create the Databricks Job**
  - Action: Using the Databricks MCP tool (`create_or_update_pipeline` or `manage_jobs`), create a job named `price_watch_daily_checker` with:
    - Task type: Python script (upload `jobs/price_watch/price_checker.py` to volume `jenn_ai_dev_kit_price_watch.raw.scripts` first, then reference it)
    - Schedule: `0 10 * * *` (daily at 10:00am, workspace timezone)
    - Libraries: `beautifulsoup4`, `lxml`, `requests` (add as job cluster libraries or via `%pip install` at top of script)
    - Cluster: serverless or existing cluster
  - Notes: Add `%pip install requests beautifulsoup4 lxml` as the first lines of `price_checker.py` if not pre-installed on the cluster.

- [x] **Task 5: Configure Databricks Secrets**
  - Action: Create a Databricks Secret scope `price-watch` with the following keys (manual step — instruct developer to run via CLI or Databricks UI):
    - `smtp_host` — e.g. `smtp.gmail.com`
    - `smtp_port` — e.g. `465`
    - `smtp_user` — sender email address
    - `smtp_password` — Gmail App Password or SendGrid API key
    - `notify_email` — recipient email address
  - Notes: CLI command: `databricks secrets create-scope price-watch` then `databricks secrets put-secret price-watch smtp_host --string-value "smtp.gmail.com"`. Document this step in a comment at the top of `price_checker.py`.

- [x] **Task 6: Update resource tracker**
  - File: `.databricks-resources.json`
  - Action: After the job and volume are created, append two new entries to the `resources` array:
    ```json
    {
      "type": "volume",
      "name": "jenn_ai_dev_kit_price_watch.raw.scripts",
      "id": "jenn_ai_dev_kit_price_watch.raw.scripts",
      "created_at": "<iso-datetime>",
      "updated_at": "<iso-datetime>"
    },
    {
      "type": "job",
      "name": "price_watch_daily_checker",
      "id": "<job-id-from-databricks>",
      "created_at": "<iso-datetime>",
      "updated_at": "<iso-datetime>"
    }
    ```

### Acceptance Criteria

- [x] **AC1 — Catalog setup**: Given `setup_catalog.py` has never been run, when it is executed on Databricks, then catalog `jenn_ai_dev_kit_price_watch`, schema `raw`, tables `watchlist` and `price_history`, and volume `scripts` all exist and are visible in Unity Catalog Explorer.

- [x] **AC2 — Add URL to watchlist**: Given `manage_watchlist.py` is open in a Databricks notebook and Cell 3 has `url_to_add` set to a valid product URL, when the cell is run, then a row is inserted into `watchlist` with the correct `url`, a non-empty `product_name`, a positive `initial_price`, a `currency` string, `date_added` as current UTC timestamp, and `is_active = true`.

- [x] **AC3 — JSON-LD scraping**: Given a product URL whose HTML contains a `<script type="application/ld+json">` block with `@type: "Product"` or `"Offer"` and a `price` field, when `scrape_price(url)` is called, then it returns the price from the JSON-LD data (not from HTML element parsing).

- [x] **AC4 — BeautifulSoup fallback**: Given a product URL with no JSON-LD markup but with a visible price element matching `[itemprop="price"]` or a common `.price` CSS class, when `scrape_price(url)` is called, then a numeric price is returned via HTML parsing.

- [x] **AC5 — No price change, no append**: Given a URL in `watchlist` where the scraped current price equals the last recorded price in `price_history`, when `price_checker.py` runs, then no new row is appended to `price_history` and no email is sent.

- [x] **AC6 — Price drop detected**: Given a URL whose current scraped price is lower than the last recorded price, when `price_checker.py` runs, then: (a) a new row is appended to `price_history` with correct `price`, `previous_price`, and a negative `price_change`; and (b) an email notification is sent containing the product name, old price, new price, and product URL.

- [x] **AC7 — Price increase tracked, not notified**: Given a URL whose current scraped price is higher than the last recorded price, when `price_checker.py` runs, then a new row IS appended to `price_history` with a positive `price_change`, but no email notification is sent.

- [x] **AC8 — Per-URL error isolation**: Given one URL in the watchlist returns an HTTP 404 or times out, when `price_checker.py` runs, then the error is printed/logged, that URL is skipped, and all remaining URLs are still processed — the job does not raise an unhandled exception.

- [x] **AC9 — No history fallback**: Given a URL that is in `watchlist` but has zero rows in `price_history`, when `price_checker.py` runs and the current price differs from `initial_price`, then a row is appended to `price_history` using `initial_price` as `previous_price`.

- [x] **AC10 — Scheduled execution**: Given the Databricks Job `price_watch_daily_checker` is configured, when viewed in the Jobs UI, then the schedule shows daily at 10:00am and a manual trigger run completes successfully.

## Review Notes

- Adversarial review completed
- Findings: 22 total, 18 fixed, 4 skipped (F7, F13, F18, F21/F22 resolved by earlier fixes)
- Resolution approach: walk-through
- New file added: `jobs/price_watch/utils.py` (shared scraping logic)

## Additional Context

### Dependencies

- `requests` — HTTP scraping
- `beautifulsoup4` — HTML fallback parsing
- `lxml` — parser backend for BeautifulSoup
- `smtplib` + `email.mime` — Python stdlib, no install needed
- Databricks Secrets scope `price-watch` with 5 keys (smtp_host, smtp_port, smtp_user, smtp_password, notify_email) — must be configured before first job run
- Unity Catalog catalog `jenn_ai_dev_kit_price_watch` — created by `setup_catalog.py`

### Testing Strategy

No test framework exists in the project. Manual testing steps:

1. **Catalog setup**: Run `setup_catalog.py` once; verify tables in Catalog Explorer under `jenn_ai_dev_kit_price_watch.raw`.
2. **Add URL**: In `manage_watchlist.py`, set `url_to_add` to a known product URL (e.g. the circuitmess.com example); run Cell 3; run Cell 4 to verify the row appeared with correct price.
3. **Simulate price drop**: Use `spark.sql("UPDATE ... SET initial_price = <higher_value> WHERE url = '...'")` in a notebook to artificially set `initial_price` higher than the current scrape price; run `price_checker.py` manually; verify email received and `price_history` row appended.
4. **Simulate no change**: Re-run `price_checker.py`; verify no new `price_history` row added for that URL and no duplicate email.
5. **Simulate scrape failure**: Add a dummy URL (e.g. `https://httpstat.us/404`) to the watchlist; run `price_checker.py`; verify it logs the error and does not crash.
6. **Job trigger**: After job creation, use "Run now" in Databricks Jobs UI; verify run completes without error.

### Notes

- **Twilio/WhatsApp (future)**: The `send_notification()` wrapper function is the only change point. Add a Twilio send alongside `send_email()` inside it.
- **Site blocking**: Some sites use Cloudflare or bot detection. The `User-Agent` header mitigates basic blocking. More advanced bypass (proxies, headless browser) is out of scope — scrape failures are gracefully handled.
- **`%pip install` in job**: If the Databricks cluster does not have `beautifulsoup4`/`lxml` pre-installed, add `%pip install beautifulsoup4 lxml` at the top of `price_checker.py` (Databricks magic command, works in both notebooks and Python scripts run as jobs).
- **Currency handling**: Initial implementation stores whatever currency symbol/string is scraped. Comparison uses the `price` float only — cross-currency comparison is not handled (out of scope).
- **Deactivating a URL**: Uses Delta `UPDATE` SQL. Requires Delta table to have `is_active` column indexed or the table is small enough that a full scan is acceptable.
