INSERT INTO `{history_tbl}` (
    steamid,
    snapshot_at,
    change_type,
    found_in_api,
    prev_visibility_state,
    community_visibility_state,
    prev_is_profile_public,
    is_profile_public,
    persona_name,
    loc_country_code,
    profile_hash
)
SELECT
    S.steamid,
    S.synced_at,
    CASE
        WHEN T.steamid IS NULL THEN 'initial'
        WHEN T.is_profile_public = TRUE AND S.is_profile_public = FALSE THEN 'public_to_private'
        WHEN T.is_profile_public = FALSE AND S.is_profile_public = TRUE THEN 'private_to_public'
        ELSE 'profile_changed'
    END AS change_type,
    S.found_in_api,
    T.community_visibility_state,
    S.community_visibility_state,
    T.is_profile_public,
    S.is_profile_public,
    S.persona_name,
    S.loc_country_code,
    S.profile_hash
FROM `{staging_tbl}` AS S
LEFT JOIN `{players_tbl}` AS T
  ON T.steamid_bucket = S.steamid_bucket
 AND T.steamid = S.steamid{bucket_filter}
WHERE T.steamid IS NULL
   OR T.profile_hash IS DISTINCT FROM S.profile_hash
