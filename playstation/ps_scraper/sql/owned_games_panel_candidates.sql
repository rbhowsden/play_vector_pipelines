SELECT account_id
FROM `{state_tbl}`
WHERE account_id_bucket BETWEEN @bucket_min AND @bucket_max
  AND (owned_games_public IS NULL OR owned_games_public = TRUE)
  AND (
      owned_games_synced_at IS NULL
      OR (
          owned_games_public = TRUE
          AND owned_games_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
      )
  ){presence_clause}
ORDER BY
    CASE WHEN presence_public = TRUE THEN 0 WHEN presence_public IS NULL THEN 1 ELSE 2 END ASC,
    CASE WHEN primary_platform = 'PS5' THEN 0 WHEN primary_platform = 'PS4' THEN 1 ELSE 2 END ASC,
    last_online_at DESC NULLS LAST,
    account_id_bucket ASC,
    owned_games_synced_at ASC NULLS FIRST,
    account_id ASC
LIMIT @limit
