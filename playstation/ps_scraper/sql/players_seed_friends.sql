MERGE `{state_tbl}` AS T
USING (
    SELECT DISTINCT
        friend_account_id AS account_id,
        COALESCE(MOD(ABS(SAFE_CAST(friend_account_id AS INT64)), {num_buckets}), 0) AS account_id_bucket
    FROM `{friends_tbl}`
    WHERE friend_account_id IS NOT NULL
      AND friend_account_id != ''
) AS S
ON T.account_id_bucket = S.account_id_bucket
   AND T.account_id = S.account_id
WHEN MATCHED AND NOT ('friend' IN UNNEST(T.sources)) THEN
    UPDATE SET
        sources = ARRAY_CONCAT(T.sources, ['friend']),
        updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (
        account_id,
        account_id_bucket,
        first_source,
        sources,
        first_seen_at,
        updated_at
    )
    VALUES (
        S.account_id,
        S.account_id_bucket,
        'friend',
        ['friend'],
        CURRENT_TIMESTAMP(),
        CURRENT_TIMESTAMP()
    )
