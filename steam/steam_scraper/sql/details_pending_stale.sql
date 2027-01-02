SELECT A.appid
FROM `{apps_tbl}` AS A
LEFT JOIN `{details_tbl}` AS D
  ON D.appid = A.appid
WHERE A.needs_detail_refresh = TRUE
   OR D.appid IS NULL
   OR (
       ABS(MOD(FARM_FINGERPRINT(CAST(A.appid AS STRING)), @stale_days))
         = MOD(UNIX_DATE(CURRENT_DATE()), @stale_days)
       AND DATE(D.updated_at) < CURRENT_DATE()
   )
   OR D.updated_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
ORDER BY A.needs_detail_refresh DESC, D.updated_at ASC NULLS FIRST, A.appid ASC
{limit_clause}
