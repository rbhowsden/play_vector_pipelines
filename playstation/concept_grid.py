import re
import time
from datetime import date
from decimal import ROUND_DOWN, Decimal
from google.cloud import bigquery
from ps_store import PAGE_SIZE, PRICE_BUCKETS, _category_grid_page

PROJECT = "ps-store-scraper"
DATASET = "ps_store"
metadata_id = f"{PROJECT}.{DATASET}.concept_metadata"
price_log_id = f"{PROJECT}.{DATASET}.concept_price_log"
price_current_id = f"{PROJECT}.{DATASET}.concept_current_price"
tier_log_id = f"{PROJECT}.{DATASET}.concept_tier_log"
tier_current_id = f"{PROJECT}.{DATASET}.concept_tier_current"

client = bigquery.Client(project=PROJECT)

metadata_schema = [
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField(
        "media",
        "RECORD",
        mode="REPEATED",
        fields=[
            bigquery.SchemaField("role", "STRING"),
            bigquery.SchemaField("type", "STRING"),
            bigquery.SchemaField("url", "STRING"),
        ],
    ),
]
price_schema = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("base_price", "NUMERIC"),
    bigquery.SchemaField("regular_discount_pct", "NUMERIC"),
    bigquery.SchemaField("discounted_price", "NUMERIC"),
    bigquery.SchemaField("plus_discount_pct", "NUMERIC"),
    bigquery.SchemaField("plus_discounted_price", "NUMERIC"),
]
tier_schema = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("tier", "STRING"),
]
for table_id, schema in (
    (metadata_id, metadata_schema),
    (price_log_id, price_schema),
    (price_current_id, price_schema),
    (tier_log_id, tier_schema),
    (tier_current_id, tier_schema),
):
    client.create_table(bigquery.Table(table_id, schema=schema), exists_ok=True)

price_cols = ["base_price", "regular_discount_pct", "discounted_price", "plus_discount_pct", "plus_discounted_price"]
tier_cols = ["tier"]


def to_number(price_text):
    if price_text == "Included":
        return None
    return 0.0 if price_text == "Free" else float(price_text.lstrip("$").replace(",", ""))


def log_changes(scraped_rows, cols, schema, current_id, log_id):
    current_rows = {}
    for row in client.query(f"SELECT * FROM `{current_id}`").result():
        current_rows[row["concept_id"]] = {
            "dt": row["dt"].isoformat(),
            "concept_id": row["concept_id"],
            **{c: float(row[c]) if isinstance(row[c], Decimal) else row[c] for c in cols},
        }

    log_rows = []
    for new_row in scraped_rows.values():
        old_row = current_rows.get(new_row["concept_id"])
        if old_row is None or any(old_row[c] != new_row[c] for c in cols):
            log_rows.append(new_row)
            current_rows[new_row["concept_id"]] = new_row

    if log_rows:
        client.load_table_from_json(
            log_rows,
            log_id,
            job_config=bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND"),
        ).result()
        client.load_table_from_json(
            list(current_rows.values()),
            current_id,
            job_config=bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_TRUNCATE"),
        ).result()
    return len(log_rows)


today = date.today().isoformat()
metadata_rows = {}
scraped_prices = {}
scraped_tiers = {}
for bucket in PRICE_BUCKETS:
    offset = 0
    while True:
        page = _category_grid_page(f"webBasePrice:{bucket}", offset)
        for concept in page["concepts"]:
            price = concept["price"]
            plus_match = re.fullmatch(r"Save ([\d.]+)% more", price["upsellText"] or "")
            regular_discount_pct = float(price["discountText"].strip("-%")) if price["discountText"] else 0.0
            plus_discount_pct = float(plus_match.group(1)) if plus_match else 0.0
            metadata_rows[concept["id"]] = {
                "concept_id": concept["id"],
                "name": concept["name"],
                "product_ids": [p["id"] for p in concept["products"]],
                "media": [
                    {"role": m["role"], "type": m["type"], "url": m["url"]}
                    for m in concept["media"]
                ],
            }
            base_price = to_number(price["basePrice"])
            scraped_prices[concept["id"]] = {
                "dt": today,
                "concept_id": concept["id"],
                "base_price": base_price,
                "regular_discount_pct": regular_discount_pct,
                "discounted_price": to_number(price["discountedPrice"]),
                "plus_discount_pct": plus_discount_pct,
                "plus_discounted_price": float(
                    (Decimal(str(base_price)) * (100 - Decimal(str(regular_discount_pct + plus_discount_pct))) / 100)
                    .quantize(Decimal("0.01"), rounding=ROUND_DOWN)
                ),
            }
            scraped_tiers[concept["id"]] = {
                "dt": today,
                "concept_id": concept["id"],
                "tier": price["upsellText"] if price["upsellText"] in ("Extra", "Premium") else "Unavailable",
            }
        if page["pageInfo"]["isLast"]:
            break
        offset += PAGE_SIZE
        time.sleep(0.2)

client.load_table_from_json(
    list(metadata_rows.values()),
    metadata_id,
    job_config=bigquery.LoadJobConfig(schema=metadata_schema, write_disposition="WRITE_TRUNCATE"),
).result()

price_changes = log_changes(scraped_prices, price_cols, price_schema, price_current_id, price_log_id)
tier_changes = log_changes(scraped_tiers, tier_cols, tier_schema, tier_current_id, tier_log_id)

print(f"Scraped {len(metadata_rows)} concepts, {price_changes} price changes, {tier_changes} tier changes")
