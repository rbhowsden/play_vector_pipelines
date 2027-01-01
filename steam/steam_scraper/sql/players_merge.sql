MERGE `{players_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.steamid_bucket = S.steamid_bucket
   AND T.steamid = S.steamid{bucket_filter}
WHEN MATCHED THEN
    UPDATE SET
        found_in_api = S.found_in_api,
        community_visibility_state = S.community_visibility_state,
        is_profile_public = S.is_profile_public,
        profile_state = S.profile_state,
        persona_name = S.persona_name,
        profile_url = S.profile_url,
        avatar_hash = S.avatar_hash,
        persona_state = S.persona_state,
        comment_permission = S.comment_permission,
        real_name = S.real_name,
        primary_clan_id = S.primary_clan_id,
        time_created = S.time_created,
        last_logoff = S.last_logoff,
        loc_country_code = S.loc_country_code,
        loc_state_code = S.loc_state_code,
        loc_city_id = S.loc_city_id,
        profile_hash = S.profile_hash,
        last_synced_at = S.synced_at,
        updated_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        steamid,
        steamid_bucket,
        found_in_api,
        community_visibility_state,
        is_profile_public,
        profile_state,
        persona_name,
        profile_url,
        avatar_hash,
        persona_state,
        comment_permission,
        real_name,
        primary_clan_id,
        time_created,
        last_logoff,
        loc_country_code,
        loc_state_code,
        loc_city_id,
        profile_hash,
        first_seen_at,
        last_synced_at,
        updated_at
    )
    VALUES (
        S.steamid,
        S.steamid_bucket,
        S.found_in_api,
        S.community_visibility_state,
        S.is_profile_public,
        S.profile_state,
        S.persona_name,
        S.profile_url,
        S.avatar_hash,
        S.persona_state,
        S.comment_permission,
        S.real_name,
        S.primary_clan_id,
        S.time_created,
        S.last_logoff,
        S.loc_country_code,
        S.loc_state_code,
        S.loc_city_id,
        S.profile_hash,
        S.synced_at,
        S.synced_at,
        S.synced_at
    )
