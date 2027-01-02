MERGE `{players_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        online_id = S.online_id,
        about_me = S.about_me,
        avatar_url = S.avatar_url,
        languages = S.languages,
        is_plus = S.is_plus,
        is_officially_verified = S.is_officially_verified,
        presence_public = S.presence_public,
        availability = S.availability,
        online_status = S.online_status,
        primary_platform = COALESCE(S.primary_platform, T.primary_platform),
        last_online_at = COALESCE(S.last_online_at, T.last_online_at),
        last_synced_at = S.synced_at,
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        online_id,
        about_me,
        avatar_url,
        languages,
        is_plus,
        is_officially_verified,
        presence_public,
        availability,
        online_status,
        primary_platform,
        last_online_at,
        first_seen_at,
        last_synced_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        S.online_id,
        S.about_me,
        S.avatar_url,
        S.languages,
        S.is_plus,
        S.is_officially_verified,
        S.presence_public,
        S.availability,
        S.online_status,
        S.primary_platform,
        S.last_online_at,
        S.synced_at,
        S.synced_at,
        S.synced_at
    )
