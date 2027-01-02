SELECT C.concept_id
FROM `{concepts_tbl}` AS C
LEFT JOIN `{games_tbl}` AS G
  ON G.concept_id = C.concept_id
WHERE C.needs_products_refresh = TRUE
   OR (
       C.products_synced_at IS NULL
       AND G.fetch_success = TRUE
       AND (G.game_product_count > 1 OR G.addon_product_count > 0)
   )
ORDER BY C.concept_id ASC
{limit_clause}
