UPDATE `{apps_tbl}`
SET needs_detail_refresh = FALSE
WHERE needs_detail_refresh = TRUE
  AND appid IN (SELECT appid FROM `{staging_tbl}`)
