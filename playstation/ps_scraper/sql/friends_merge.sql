MERGE `{friends_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id
   AND T.friend_account_id = S.friend_account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        last_synced_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        friend_account_id,
        first_seen_at,
        last_synced_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        S.friend_account_id,
        S.synced_at,
        S.synced_at
    )
