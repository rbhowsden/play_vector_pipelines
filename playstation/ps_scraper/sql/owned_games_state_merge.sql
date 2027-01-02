MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        owned_games_public = S.is_public,
        owned_games_synced_at = S.snapshot_at,
        last_played_at = COALESCE(S.last_played_at, T.last_played_at),
        updated_at = S.snapshot_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        first_source,
        sources,
        owned_games_public,
        last_played_at,
        owned_games_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        'direct',
        ['direct'],
        S.is_public,
        S.last_played_at,
        S.snapshot_at,
        S.snapshot_at,
        S.snapshot_at
    )
