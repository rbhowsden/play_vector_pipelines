MERGE `{state_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        online_id = COALESCE(S.online_id, T.online_id),
        sources = IF(
            S.source IN UNNEST(T.sources),
            T.sources,
            ARRAY_CONCAT(T.sources, [S.source])
        ),
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        online_id,
        first_source,
        sources,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        S.online_id,
        S.source,
        [S.source],
        S.synced_at,
        S.synced_at
    )
