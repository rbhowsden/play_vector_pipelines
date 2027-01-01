MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.appid = S.appid
WHEN MATCHED THEN
    UPDATE SET
        tier = S.tier,
        catalog_review_count = S.catalog_review_count,
        last_synced_catalog_review_count = S.last_synced_catalog_review_count,
        high_watermark_updated_unix = S.high_watermark_updated_unix,
        backfill_cursor = S.backfill_cursor,
        backfill_floor_updated_unix = S.backfill_floor_updated_unix,
        backfill_complete = S.backfill_complete,
        total_pages_fetched = S.total_pages_fetched,
        total_reviews_fetched = S.total_reviews_fetched,
        last_incremental_at = S.last_incremental_at,
        last_backfill_at = S.last_backfill_at,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        appid,
        tier,
        catalog_review_count,
        last_synced_catalog_review_count,
        high_watermark_updated_unix,
        backfill_cursor,
        backfill_floor_updated_unix,
        backfill_complete,
        total_pages_fetched,
        total_reviews_fetched,
        last_incremental_at,
        last_backfill_at,
        updated_at
    )
    VALUES (
        S.appid,
        S.tier,
        S.catalog_review_count,
        S.last_synced_catalog_review_count,
        S.high_watermark_updated_unix,
        S.backfill_cursor,
        S.backfill_floor_updated_unix,
        S.backfill_complete,
        S.total_pages_fetched,
        S.total_reviews_fetched,
        S.last_incremental_at,
        S.last_backfill_at,
        S.updated_at
    )
