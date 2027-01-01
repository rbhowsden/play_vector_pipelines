MERGE `{state_tbl}` AS T
USING (
    SELECT
        author_steamid AS steamid,
        COALESCE(MOD(ABS(SAFE_CAST(author_steamid AS INT64)), {num_buckets}), 0) AS steamid_bucket,
        COUNT(*) AS review_count,
        MAX(timestamp_created) AS last_review_at
    FROM `{reviews_tbl}`
    WHERE author_steamid IS NOT NULL
      AND author_steamid != ''
    GROUP BY author_steamid
) AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid
WHEN MATCHED AND (
    T.review_count != S.review_count
    OR T.last_review_at IS DISTINCT FROM S.last_review_at
    OR NOT ('review' IN UNNEST(T.sources))
) THEN
    UPDATE SET
        review_count = S.review_count,
        last_review_at = S.last_review_at,
        sources = IF('review' IN UNNEST(T.sources), T.sources, ARRAY_CONCAT(T.sources, ['review'])),
        updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        first_source,
        sources,
        review_count,
        last_review_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        'review',
        ['review'],
        S.review_count,
        S.last_review_at,
        CURRENT_TIMESTAMP(),
        CURRENT_TIMESTAMP()
    )
