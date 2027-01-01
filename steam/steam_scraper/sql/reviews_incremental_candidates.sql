SELECT *
FROM `{state_tbl}`
WHERE high_watermark_updated_unix IS NOT NULL
  AND (
      (tier = 'HOT' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 20 HOUR)))
      OR (tier = 'WARM' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR)))
      OR (tier = 'COLD' AND catalog_review_count > IFNULL(last_synced_catalog_review_count, 0))
  )
ORDER BY
    CASE tier WHEN 'HOT' THEN 1 WHEN 'WARM' THEN 2 ELSE 3 END,
    last_incremental_at ASC NULLS FIRST,
    catalog_review_count DESC
LIMIT @limit
