INSERT INTO `{history_tbl}` (
    product_id,
    concept_id,
    snapshot_at,
    content_hash,
    name,
    top_category,
    store_display_classification,
    is_free,
    original_price_cents,
    final_price_cents,
    discount_pct,
    plus_final_price_cents,
    plus_discount_pct,
    promo_start_at,
    promo_end_at,
    subscription_brands,
    subscription_collection_ids,
    entitlement_full_game_concept_ids
)
SELECT
    S.product_id,
    S.concept_id,
    S.enriched_at,
    S.content_hash,
    S.name,
    S.top_category,
    S.store_display_classification,
    S.is_free,
    S.original_price_cents,
    S.final_price_cents,
    S.discount_pct,
    S.plus_final_price_cents,
    S.plus_discount_pct,
    S.promo_start_at,
    S.promo_end_at,
    S.subscription_brands,
    S.subscription_collection_ids,
    S.entitlement_full_game_concept_ids
FROM `{staging_tbl}` AS S
LEFT JOIN `{products_tbl}` AS T
  ON T.product_id = S.product_id
WHERE T.product_id IS NULL
   OR T.content_hash IS DISTINCT FROM S.content_hash
