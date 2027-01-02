MERGE `{concepts_tbl}` AS T
USING (
    SELECT
        S.concept_id,
        S.name,
        S.source,
        S.synced_at,
        ARRAY(
            SELECT DISTINCT src
            FROM UNNEST(ARRAY_CONCAT(COALESCE(EXISTING.sources, []), [S.source])) AS src
        ) AS merged_sources
    FROM `{staging_tbl}` AS S
    LEFT JOIN `{concepts_tbl}` AS EXISTING
      ON EXISTING.concept_id = S.concept_id
) AS S
ON T.concept_id = S.concept_id
WHEN MATCHED THEN
    UPDATE SET
        name = COALESCE(S.name, T.name),
        sources = S.merged_sources,
        last_synced_at = S.synced_at
WHEN NOT MATCHED THEN
    INSERT (
        concept_id,
        name,
        first_source,
        sources,
        first_seen_at,
        last_synced_at,
        needs_detail_refresh,
        needs_products_refresh,
        products_synced_at
    )
    VALUES (
        S.concept_id,
        S.name,
        S.source,
        [S.source],
        S.synced_at,
        S.synced_at,
        TRUE,
        FALSE,
        NULL
    )
