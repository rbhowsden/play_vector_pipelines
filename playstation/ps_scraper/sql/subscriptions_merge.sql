MERGE `{subscriptions_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.concept_id = S.concept_id
WHEN MATCHED THEN
    UPDATE SET
        subscription_brands = S.subscription_brands,
        subscription_collection_ids = S.subscription_collection_ids,
        subscriptions_hash = S.subscriptions_hash,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        concept_id,
        subscription_brands,
        subscription_collection_ids,
        subscriptions_hash,
        updated_at
    )
    VALUES (
        S.concept_id,
        S.subscription_brands,
        S.subscription_collection_ids,
        S.subscriptions_hash,
        S.updated_at
    )
