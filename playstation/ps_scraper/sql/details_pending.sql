SELECT concept_id
FROM `{concepts_tbl}`
{where_clause}
ORDER BY needs_detail_refresh DESC, concept_id ASC
{limit_clause}
