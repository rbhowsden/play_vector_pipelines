MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        friends_public = S.friends_public,
        friends_synced_at = S.synced_at,
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        first_source,
        sources,
        friends_public,
        friends_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        'direct',
        ['direct'],
        S.friends_public,
        S.synced_at,
        S.synced_at,
        S.synced_at
    )
