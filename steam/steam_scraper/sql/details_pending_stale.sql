SELECT A.appid
FROM `{apps_tbl}` AS A
LEFT JOIN `{details_tbl}` AS D
  ON D.appid = A.appid
WHERE A.needs_detail_refresh = TRUE
   OR D.appid IS NULL
   OR D.updated_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
ORDER BY A.needs_detail_refresh DESC, D.updated_at ASC NULLS FIRST, A.appid ASC
{limit_clause}
