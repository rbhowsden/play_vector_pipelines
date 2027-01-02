MERGE `{state_tbl}` AS T
USING (
    WITH recent_velocity AS (
        SELECT
            appid,
            COUNT(*) AS reviews_30d
        FROM `{reviews_tbl}`
        WHERE month >= DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY), MONTH)
          AND timestamp_created >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
        GROUP BY appid
    )
    SELECT
        D.appid,
        IFNULL(R.review_count, 0) AS catalog_review_count,
        CASE
            WHEN IFNULL(V.reviews_30d, 0) >= 600 THEN 'HOT'
            WHEN IFNULL(V.reviews_30d, 0) >= 200 THEN 'WARM'
            ELSE 'COLD'
        END AS tier
    FROM `{details_tbl}` AS D
    LEFT JOIN `{ratings_tbl}` AS R
      ON R.appid = D.appid
    LEFT JOIN recent_velocity AS V
      ON V.appid = D.appid
    WHERE IFNULL(R.review_count, 0) > 0
       OR D.is_coming_soon = FALSE
) AS S
ON T.appid = S.appid
WHEN MATCHED AND (
    T.catalog_review_count IS DISTINCT FROM S.catalog_review_count
    OR T.tier IS DISTINCT FROM S.tier
) THEN
    UPDATE SET
        catalog_review_count = S.catalog_review_count,
        tier = S.tier,
        backfill_complete = IF(
            T.catalog_review_count = 0
            AND S.catalog_review_count > 0
            AND T.high_watermark_updated_unix IS NULL,
            FALSE,
            T.backfill_complete
        ),
        updated_at = CURRENT_TIMESTAMP()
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
        NULL,
        NULL,
        NULL,
        NULL,
        FALSE,
        0,
        0,
        NULL,
        NULL,
        CURRENT_TIMESTAMP()
    )
