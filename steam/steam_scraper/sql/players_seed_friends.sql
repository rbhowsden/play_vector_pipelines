MERGE `{state_tbl}` AS T
USING (
    SELECT DISTINCT
        friend_steamid AS steamid,
        COALESCE(MOD(ABS(SAFE_CAST(friend_steamid AS INT64)), {num_buckets}), 0) AS steamid_bucket
    FROM `{friends_tbl}`
    WHERE friend_steamid IS NOT NULL
      AND friend_steamid != ''
) AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid
WHEN MATCHED AND NOT ('friend' IN UNNEST(T.sources)) THEN
    UPDATE SET
        sources = ARRAY_CONCAT(T.sources, ['friend']),
        updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        first_source,
        sources,
        review_count,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        'friend',
        ['friend'],
        0,
        CURRENT_TIMESTAMP(),
        CURRENT_TIMESTAMP()
    )
