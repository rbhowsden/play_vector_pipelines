INSERT INTO `{history_tbl}` (
    concept_id,
    snapshot_at,
    pricing_hash,
    default_sku_id,
    is_free,
    original_price_cents,
    final_price_cents,
    discount_pct,
    plus_final_price_cents,
    plus_discount_pct,
    promo_id,
    promo_start_at,
    promo_end_at,
    is_best_selling,
    is_trending
)
SELECT
    S.concept_id,
    S.updated_at,
    S.pricing_hash,
    S.default_sku_id,
    S.is_free,
    S.original_price_cents,
    S.final_price_cents,
    S.discount_pct,
    S.plus_final_price_cents,
    S.plus_discount_pct,
    S.promo_id,
    S.promo_start_at,
    S.promo_end_at,
    S.is_best_selling,
    S.is_trending
FROM `{staging_tbl}` AS S
LEFT JOIN `{pricing_tbl}` AS T
  ON T.concept_id = S.concept_id
WHERE T.concept_id IS NULL
   OR T.pricing_hash IS DISTINCT FROM S.pricing_hash
