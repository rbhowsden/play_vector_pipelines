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
  )
ORDER BY account_id_bucket ASC, owned_games_synced_at ASC NULLS FIRST, account_id ASC
LIMIT @limit
