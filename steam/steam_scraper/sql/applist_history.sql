INSERT INTO `{history_tbl}` (observed_dt, appid, change_type, old_value, new_value)
SELECT
    DATE(S.synced_at) AS observed_dt,
    S.appid,
    c.change_type,
    c.old_value,
    c.new_value
FROM `{staging_tbl}` AS S
LEFT JOIN `{apps_tbl}` AS T
  ON T.appid = S.appid
CROSS JOIN UNNEST([
    STRUCT('new_app' AS change_type, CAST(NULL AS STRING) AS old_value, S.name AS new_value),
    STRUCT('name', T.name, S.name),
    STRUCT('app_type', T.app_type, S.app_type),
    STRUCT(
        'last_modified',
        FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', T.last_modified),
        FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', S.last_modified)
    ),
    STRUCT(
        'price_change_number',
        CAST(T.price_change_number AS STRING),
        CAST(S.price_change_number AS STRING)
    )
]) AS c
WHERE (T.appid IS NULL AND c.change_type = 'new_app')
   OR (T.appid IS NOT NULL AND c.change_type != 'new_app' AND c.old_value IS DISTINCT FROM c.new_value)
