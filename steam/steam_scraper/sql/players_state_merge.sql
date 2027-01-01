MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        found_in_api = S.found_in_api,
        is_profile_public = S.is_profile_public,
        summary_synced_at = S.synced_at,
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        first_source,
        sources,
        review_count,
        found_in_api,
        is_profile_public,
        summary_synced_at,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        'direct',
        ['direct'],
        0,
        S.found_in_api,
        S.is_profile_public,
        S.synced_at,
        S.synced_at,
        S.synced_at
    )
