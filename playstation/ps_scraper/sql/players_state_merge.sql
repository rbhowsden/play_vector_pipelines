MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        online_id = COALESCE(S.online_id, T.online_id),
        is_plus = S.is_plus,
        presence_public = S.presence_public,
        primary_platform = COALESCE(S.primary_platform, T.primary_platform),
        last_online_at = COALESCE(S.last_online_at, T.last_online_at),
        profile_synced_at = S.synced_at,
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        online_id,
        first_source,
        sources,
        is_plus,
        presence_public,
        primary_platform,
        last_online_at,
        profile_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        S.online_id,
        'direct',
        ['direct'],
        S.is_plus,
        S.presence_public,
        S.primary_platform,
        S.last_online_at,
        S.synced_at,
        S.synced_at,
        S.synced_at
    )
