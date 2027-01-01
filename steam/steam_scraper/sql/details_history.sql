INSERT INTO `{history_tbl}` (
    appid,
    snapshot_at,
    content_hash,
    fetch_success_code,
    visible,
    name,
    is_free,
    final_price_cents,
    original_price_cents,
    discount_pct,
    release_date,
    is_coming_soon,
    is_early_access,
    review_count,
    review_pct,
    review_score,
    tag_ids,
    tag_weights_json,
    steam_deck_compat,
    assets_last_modified_unix,
    short_description
)
SELECT
    S.appid,
    S.enriched_at,
    S.content_hash,
    S.fetch_success_code,
    S.visible,
    S.name,
    S.is_free,
    S.final_price_cents,
    S.original_price_cents,
    S.discount_pct,
    S.release_date,
    S.is_coming_soon,
    S.is_early_access,
    S.review_count,
    S.review_pct,
    S.review_score,
    S.tag_ids,
    S.tag_weights_json,
    S.steam_deck_compat,
    S.assets_last_modified_unix,
    S.short_description
FROM `{staging_tbl}` AS S
LEFT JOIN `{details_tbl}` AS T
  ON T.appid = S.appid
WHERE T.appid IS NULL
   OR T.content_hash IS DISTINCT FROM S.content_hash
