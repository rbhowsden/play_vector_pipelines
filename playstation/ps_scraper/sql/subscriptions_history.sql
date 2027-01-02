INSERT INTO `{history_tbl}` (
    concept_id,
    snapshot_at,
    subscriptions_hash,
    subscription_brands,
    subscription_collection_ids
)
SELECT
    S.concept_id,
    S.updated_at,
    S.subscriptions_hash,
    S.subscription_brands,
    S.subscription_collection_ids
FROM `{staging_tbl}` AS S
LEFT JOIN `{subscriptions_tbl}` AS T
  ON T.concept_id = S.concept_id
WHERE (T.concept_id IS NULL AND ARRAY_LENGTH(S.subscription_brands) > 0)
   OR (T.concept_id IS NOT NULL AND T.subscriptions_hash IS DISTINCT FROM S.subscriptions_hash)
