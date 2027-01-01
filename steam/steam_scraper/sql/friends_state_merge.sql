MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        friends_public = S.friends_public,
        friends_synced_at = S.synced_at,
        updated_at = S.synced_at
