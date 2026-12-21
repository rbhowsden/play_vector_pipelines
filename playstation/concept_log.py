from datetime import date
from google.cloud import bigquery
from ps_store import discover_concept_ids

PROJECT = "ps-store-scraper"
DATASET = "ps_store"
TABLE = "concept_discovery"

client = bigquery.Client(project=PROJECT)

schema = [
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("discovered_date", "DATE", mode="REQUIRED"),
]
client.create_table(bigquery.Table(f"{PROJECT}.{DATASET}.{TABLE}", schema=schema), exists_ok=True)

existing = {
    row["concept_id"]
    for row in client.query(f"SELECT concept_id FROM `{PROJECT}.{DATASET}.{TABLE}`").result()
}

discovered = set(discover_concept_ids(filters=[
    "conceptReleaseDate:last_thirty_days",
    "conceptReleaseDate:next_thirty_days",
]))
new_ids = discovered - existing

if new_ids:
    today = date.today().isoformat()
    rows = [{"concept_id": cid, "discovered_date": today} for cid in sorted(new_ids)]
    errors = client.insert_rows_json(f"{PROJECT}.{DATASET}.{TABLE}", rows)
    if errors:
        raise RuntimeError(f"BigQuery insert errors: {errors}")
    print(f"Added {len(new_ids)} new concept IDs")
else:
    print("No new concept IDs")

print(f"Total known: {len(existing) + len(new_ids)}")
