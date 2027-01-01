MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        found_in_api = IF(S.is_public, TRUE, T.found_in_api),
        is_profile_public = IF(S.is_public, TRUE, T.is_profile_public),
        owned_games_public = S.is_public,
        wishlist_synced_at = S.snapshot_at,
        updated_at = S.snapshot_at
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        first_source,
        sources,
        review_count,
        found_in_api,
        is_profile_public,
        owned_games_public,
        wishlist_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        'direct',
        ['direct'],
        0,
        IF(S.is_public, TRUE, NULL),
        IF(S.is_public, TRUE, NULL),
        S.is_public,
        S.snapshot_at,
        S.snapshot_at,
        S.snapshot_at
    )
