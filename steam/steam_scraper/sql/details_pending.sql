SELECT appid
FROM `{apps_tbl}`
WHERE needs_detail_refresh = TRUE
ORDER BY appid ASC
{limit_clause}
