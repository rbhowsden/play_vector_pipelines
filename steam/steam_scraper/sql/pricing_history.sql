INSERT INTO `{history_tbl}` (
    appid,
    snapshot_at,
    pricing_hash,
    is_free,
    final_price_cents,
    original_price_cents,
    discount_pct,
    discount_end_at
)
SELECT
    S.appid,
    S.updated_at,
    S.pricing_hash,
    S.is_free,
    S.final_price_cents,
    S.original_price_cents,
    S.discount_pct,
    S.discount_end_at
FROM `{staging_tbl}` AS S
LEFT JOIN `{pricing_tbl}` AS T
  ON T.appid = S.appid
WHERE T.appid IS NULL
   OR T.pricing_hash IS DISTINCT FROM S.pricing_hash
