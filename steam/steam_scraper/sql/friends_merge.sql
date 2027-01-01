MERGE `{friends_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid
   AND T.friend_steamid = S.friend_steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        relationship = S.relationship,
        friend_since = COALESCE(S.friend_since, T.friend_since),
        last_synced_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        friend_steamid,
        relationship,
        friend_since,
        first_seen_at,
        last_synced_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        S.friend_steamid,
        S.relationship,
        S.friend_since,
        S.synced_at,
        S.synced_at
    )
