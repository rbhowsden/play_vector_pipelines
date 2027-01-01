MERGE `{apps_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.appid = S.appid
WHEN MATCHED AND (
    T.name IS DISTINCT FROM S.name
    OR T.app_type IS DISTINCT FROM S.app_type
    OR T.last_modified IS DISTINCT FROM S.last_modified
    OR T.price_change_number IS DISTINCT FROM S.price_change_number
) THEN
    UPDATE SET
        name = S.name,
        app_type = S.app_type,
        last_modified = S.last_modified,
        price_change_number = S.price_change_number,
        updated_at = S.synced_at,
        needs_detail_refresh = IF(
            T.last_modified IS DISTINCT FROM S.last_modified
            OR T.price_change_number IS DISTINCT FROM S.price_change_number,
            TRUE,
            T.needs_detail_refresh
        )
WHEN NOT MATCHED THEN
    INSERT (
        appid,
        name,
        app_type,
        last_modified,
        price_change_number,
        first_seen_at,
        updated_at,
        needs_detail_refresh
    )
    VALUES (
        S.appid,
        S.name,
        S.app_type,
        S.last_modified,
        S.price_change_number,
        S.synced_at,
        S.synced_at,
        TRUE
    )
