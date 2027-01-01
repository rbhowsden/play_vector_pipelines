MERGE `{state_tbl}` AS T
USING `{players_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid
WHEN MATCHED AND (
    T.summary_synced_at IS NULL
    OR T.summary_synced_at < S.last_synced_at
) THEN
    UPDATE SET
        found_in_api = S.found_in_api,
        is_profile_public = S.is_profile_public,
        summary_synced_at = S.last_synced_at,
        updated_at = CURRENT_TIMESTAMP()
