MERGE `{media_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.concept_id = S.concept_id
WHEN MATCHED THEN
    UPDATE SET
        master_image_url = S.master_image_url,
        cover_image_url = S.cover_image_url,
        background_image_url = S.background_image_url,
        logo_image_url = S.logo_image_url,
        screenshot_urls = S.screenshot_urls,
        trailer_urls = S.trailer_urls,
        trailer_hls_urls = S.trailer_hls_urls,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        concept_id,
        master_image_url,
        cover_image_url,
        background_image_url,
        logo_image_url,
        screenshot_urls,
        trailer_urls,
        trailer_hls_urls,
        updated_at
    )
    VALUES (
        S.concept_id,
        S.master_image_url,
        S.cover_image_url,
        S.background_image_url,
        S.logo_image_url,
        S.screenshot_urls,
        S.trailer_urls,
        S.trailer_hls_urls,
        S.updated_at
    )
