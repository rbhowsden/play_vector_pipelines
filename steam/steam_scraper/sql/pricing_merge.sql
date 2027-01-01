MERGE `{pricing_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.appid = S.appid
WHEN MATCHED THEN
    UPDATE SET
        is_free = S.is_free,
        package_id = S.package_id,
        purchase_option_name = S.purchase_option_name,
        included_game_count = S.included_game_count,
        final_price_cents = S.final_price_cents,
        original_price_cents = S.original_price_cents,
        discount_pct = S.discount_pct,
        discount_amount_cents = S.discount_amount_cents,
        discount_description = S.discount_description,
        discount_end_at = S.discount_end_at,
        formatted_final_price = S.formatted_final_price,
        formatted_original_price = S.formatted_original_price,
        pricing_hash = S.pricing_hash,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        appid,
        is_free,
        package_id,
        purchase_option_name,
        included_game_count,
        final_price_cents,
        original_price_cents,
        discount_pct,
        discount_amount_cents,
        discount_description,
        discount_end_at,
        formatted_final_price,
        formatted_original_price,
        pricing_hash,
        updated_at
    )
    VALUES (
        S.appid,
        S.is_free,
        S.package_id,
        S.purchase_option_name,
        S.included_game_count,
        S.final_price_cents,
        S.original_price_cents,
        S.discount_pct,
        S.discount_amount_cents,
        S.discount_description,
        S.discount_end_at,
        S.formatted_final_price,
        S.formatted_original_price,
        S.pricing_hash,
        S.updated_at
    )
