MERGE `{concepts_tbl}` AS T
USING (
    SELECT
        S.concept_id,
        S.name,
        S.fetch_success,
        S.game_product_count,
        (
            G.concept_id IS NULL
            OR TO_JSON_STRING(S.game_product_ids) != TO_JSON_STRING(G.game_product_ids)
        ) AS game_products_changed
    FROM `{staging_tbl}` AS S
    LEFT JOIN `{games_tbl}` AS G
      ON G.concept_id = S.concept_id
) AS SRC
ON T.concept_id = SRC.concept_id
WHEN MATCHED THEN
    UPDATE SET
        name = COALESCE(SRC.name, T.name),
        needs_detail_refresh = FALSE,
        needs_products_refresh = CASE
            WHEN SRC.fetch_success
                 AND SRC.game_product_count > 1
                 AND (T.products_synced_at IS NULL OR SRC.game_products_changed)
            THEN TRUE
            ELSE T.needs_products_refresh
        END
