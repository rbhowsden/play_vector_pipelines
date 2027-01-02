CREATE OR REPLACE VIEW `{view_tbl}` AS
SELECT
    title_id,
    concept_id,
    name,
    default_product_id,
    updated_at
FROM `{games_tbl}`,
UNNEST(title_ids) AS title_id
WHERE fetch_success = TRUE
