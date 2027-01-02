UPDATE `{concepts_tbl}`
SET
    needs_products_refresh = FALSE,
    products_synced_at = @synced_at
WHERE concept_id IN UNNEST(@concept_ids)
