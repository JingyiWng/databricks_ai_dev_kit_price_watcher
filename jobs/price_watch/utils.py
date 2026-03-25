import json
import time
import requests
from bs4 import BeautifulSoup

_RETRYABLE_STATUS = {429, 503}
_MAX_RETRIES = 3


def scrape_price(url):
    """
    Scrape product name, price, and currency from a URL.

    Strategy:
      1. JSON-LD structured data (<script type="application/ld+json"> with @type Product/Offer)
      2. BeautifulSoup HTML fallback using common price CSS selectors

    Retries up to 3 times with exponential backoff on transient errors
    (timeout, connection error, HTTP 429/503).

    Returns:
        (product_name: str, price: float, currency: str)

    Raises:
        ValueError if price cannot be determined.
        requests.exceptions.RequestException after all retries exhausted.
    """
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        )
    }

    last_exc = None
    for attempt in range(1, _MAX_RETRIES + 1):
        try:
            response = requests.get(url, timeout=30, headers=headers)
            if response.status_code in _RETRYABLE_STATUS:
                raise requests.exceptions.HTTPError(
                    f"HTTP {response.status_code}", response=response
                )
            response.raise_for_status()
            break  # success — exit retry loop
        except (requests.exceptions.Timeout,
                requests.exceptions.ConnectionError,
                requests.exceptions.HTTPError) as e:
            last_exc = e
            if attempt < _MAX_RETRIES:
                wait = 2 ** (attempt - 1)  # 1s, 2s, 4s
                print(f"Transient error on attempt {attempt} for {url}: {e}. Retrying in {wait}s...")
                time.sleep(wait)
            else:
                raise last_exc
    soup = BeautifulSoup(response.text, "lxml")

    # --- JSON-LD path ---
    for tag in soup.find_all("script", type="application/ld+json"):
        try:
            data = json.loads(tag.string or "")
        except (json.JSONDecodeError, TypeError):
            continue

        # data may be a single dict or a list
        items = data if isinstance(data, list) else [data]
        for item in items:
            item_type = item.get("@type", "")
            if item_type in ("Product", "Offer"):
                # Product wraps offers; Offer has price directly
                offer = item.get("offers", item)
                if isinstance(offer, list):
                    offer = offer[0]
                price_raw = offer.get("price") or item.get("price")
                if price_raw is not None:
                    try:
                        price = float(str(price_raw).replace(",", "").strip())
                    except ValueError:
                        continue
                    product_name = item.get("name", "")
                    currency = offer.get("priceCurrency", item.get("priceCurrency", ""))
                    return product_name, price, currency

    # --- BeautifulSoup HTML fallback ---
    selectors = [
        "[itemprop='price']",
        ".price",
        ".product-price",
        ".product__price",
        "[class*='price']",
    ]
    for selector in selectors:
        el = soup.select_one(selector)
        if el:
            raw = el.get_text(strip=True)
            # Strip USD/CAD symbols, currency codes, thousands separators,
            # non-breaking spaces; take first value if a range (e.g. "$10–$20")
            cleaned = raw.split("–")[0].split("-")[0]
            cleaned = (
                cleaned
                .replace("$", "")
                .replace("CAD", "")
                .replace("USD", "")
                .replace(",", "")
                .replace("\xa0", "")  # non-breaking space
                .strip()
            )
            try:
                price = float(cleaned)
                return "", price, ""
            except ValueError:
                continue

    raise ValueError(f"Could not determine price from URL: {url}")
