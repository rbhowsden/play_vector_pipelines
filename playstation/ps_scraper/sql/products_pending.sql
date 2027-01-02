SELECT concept_id
FROM `{concepts_tbl}`
WHERE needs_products_refresh = TRUE
ORDER BY concept_id ASC
{limit_clause}
