SELECT steamid
FROM `{state_tbl}`
WHERE steamid_bucket BETWEEN @bucket_min AND @bucket_max
  AND is_profile_public = TRUE
  AND (owned_games_public IS NULL OR owned_games_public = TRUE)
  AND (
      {enroll_clause}
      OR (
          owned_games_public = TRUE
          AND owned_games_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
      )
  )
ORDER BY steamid_bucket ASC, owned_games_synced_at ASC NULLS FIRST, last_review_at DESC NULLS LAST, steamid ASC
LIMIT @limit
