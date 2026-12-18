import sys
import time
from datetime import date
import requests
from google.cloud import bigquery
from ps_http import USER_AGENT
from ps_store import NEXT_DATA_RE, _extract_json, _widget_cache

PROJECT = "ps-store-scraper"
DATASET = "ps_store"
metadata_id = f"{PROJECT}.{DATASET}.concept_metadata"
page_id = f"{PROJECT}.{DATASET}.concept_page"
rating_log_id = f"{PROJECT}.{DATASET}.concept_rating_log"
error_id = f"{PROJECT}.{DATASET}.concept_page_error"
BATCH_SIZE = 100

limit = int(sys.argv[1]) if len(sys.argv) > 1 else None

client = bigquery.Client(project=PROJECT)

page_schema = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("default_product_id", "STRING"),
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("tagline", "STRING"),
    bigquery.SchemaField("description", "STRING"),
    bigquery.SchemaField("publisher", "STRING"),
    bigquery.SchemaField("release_date", "TIMESTAMP"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("platforms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("content_rating_authority", "STRING"),
    bigquery.SchemaField("content_rating", "STRING"),
    bigquery.SchemaField("content_rating_descriptors", "STRING", mode="REPEATED"),
]
rating_schema = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("average_rating", "NUMERIC"),
    bigquery.SchemaField("total_ratings_count", "INT64"),
    bigquery.SchemaField("star_5_pct", "INT64"),
    bigquery.SchemaField("star_4_pct", "INT64"),
    bigquery.SchemaField("star_3_pct", "INT64"),
    bigquery.SchemaField("star_2_pct", "INT64"),
    bigquery.SchemaField("star_1_pct", "INT64"),
]
error_schema = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("error", "STRING"),
]
for table_id, schema in ((page_id, page_schema), (rating_log_id, rating_schema), (error_id, error_schema)):
    client.create_table(bigquery.Table(table_id, schema=schema), exists_ok=True)

concept_ids = [
    row["concept_id"]
    for row in client.query(
        f"SELECT concept_id FROM `{metadata_id}` "
        f"WHERE concept_id NOT IN (SELECT concept_id FROM `{page_id}`) "
        f"AND concept_id NOT IN (SELECT concept_id FROM `{error_id}`) "
        f"ORDER BY CAST(concept_id AS INT64)"
    ).result()
][:limit]

today = date.today().isoformat()
for start in range(0, len(concept_ids), BATCH_SIZE):
    page_rows = []
    rating_rows = []
    error_rows = []
    for concept_id in concept_ids[start:start + BATCH_SIZE]:
        try:
            response = requests.get(
                f"https://store.playstation.com/en-us/concept/{concept_id}",
                headers={"User-Agent": USER_AGENT},
                timeout=15,
            )
            response.raise_for_status()
            batarangs = _extract_json(NEXT_DATA_RE, response.text)["props"]["pageProps"]["batarangs"]

            rating_cache = _widget_cache(batarangs, "star-rating")
            product_ref = rating_cache[f"Concept:{concept_id}"]["defaultProduct"]["__ref"]
            product = rating_cache[product_ref]
            star_rating = product["starRating"]
            distribution = {
                int(entry["rating"]): entry["percentageRaw"]
                for entry in star_rating.get("ratingsDistribution") or []
            }

            info_product = _widget_cache(batarangs, "info")[product_ref]
            descriptions = {entry["type"]: entry["value"] for entry in info_product.get("descriptions") or []}
            content_rating = _widget_cache(batarangs, "content-rating")[product_ref].get("contentRating") or {}

            page_row = {
                "dt": today,
                "concept_id": concept_id,
                "default_product_id": product_ref.split(":", 1)[1],
                "name": product.get("name"),
                "tagline": descriptions.get("SHORT"),
                "description": descriptions.get("LONG"),
                "publisher": info_product.get("publisherName"),
                "release_date": info_product.get("releaseDate"),
                "genres": list(dict.fromkeys(g["value"] for g in info_product.get("localizedGenres") or [])),
                "platforms": info_product.get("platforms") or [],
                "content_rating_authority": content_rating.get("authority"),
                "content_rating": content_rating.get("name"),
                "content_rating_descriptors": [d["description"] for d in content_rating.get("descriptors") or []],
            }
            rating_row = {
                "dt": today,
                "concept_id": concept_id,
                "average_rating": star_rating.get("averageRating"),
                "total_ratings_count": star_rating.get("totalRatingsCount"),
                "star_5_pct": distribution.get(5),
                "star_4_pct": distribution.get(4),
                "star_3_pct": distribution.get(3),
                "star_2_pct": distribution.get(2),
                "star_1_pct": distribution.get(1),
            }
        except Exception as error:
            error_rows.append({"dt": today, "concept_id": concept_id, "error": f"{type(error).__name__}: {error}"})
        else:
            page_rows.append(page_row)
            rating_rows.append(rating_row)
        time.sleep(0.5)

    for rows, table_id, schema in (
        (rating_rows, rating_log_id, rating_schema),
        (page_rows, page_id, page_schema),
        (error_rows, error_id, error_schema),
    ):
        if rows:
            client.load_table_from_json(
                rows,
                table_id,
                job_config=bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND"),
            ).result()
    print(f"Batch {start // BATCH_SIZE + 1}: {len(page_rows)} scraped, {len(error_rows)} errors")

print(f"Processed {len(concept_ids)} concepts")
