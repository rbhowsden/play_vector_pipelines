MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        owned_games_public = S.is_public,
        owned_games_synced_at = S.snapshot_at,
        last_played_at = COALESCE(S.last_played_at, T.last_played_at),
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
        last_played_at,
        owned_games_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        'direct',
        ['direct'],
        0,
        TRUE,
        S.is_public,
        S.is_public,
        S.last_played_at,
        S.snapshot_at,
        S.snapshot_at,
        S.snapshot_at
    )
