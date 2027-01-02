MERGE `{pricing_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.concept_id = S.concept_id
WHEN MATCHED THEN
    UPDATE SET
        default_sku_id = S.default_sku_id,
        is_free = S.is_free,
        original_price_cents = S.original_price_cents,
        final_price_cents = S.final_price_cents,
        discount_pct = S.discount_pct,
        plus_final_price_cents = S.plus_final_price_cents,
        plus_discount_pct = S.plus_discount_pct,
        promo_id = S.promo_id,
        promo_start_at = S.promo_start_at,
        promo_end_at = S.promo_end_at,
        is_best_selling = S.is_best_selling,
        is_trending = S.is_trending,
        pricing_hash = S.pricing_hash,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        concept_id,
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
        is_trending,
        pricing_hash,
        updated_at
    )
    VALUES (
        S.concept_id,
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
        S.is_trending,
        S.pricing_hash,
        S.updated_at
    )
