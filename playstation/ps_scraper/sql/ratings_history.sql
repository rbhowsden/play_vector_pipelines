INSERT INTO `{history_tbl}` (
    concept_id,
    snapshot_at,
    ratings_hash,
    star_rating_score,
    star_rating_total,
    star_5_count,
    star_4_count,
    star_3_count,
    star_2_count,
    star_1_count
)
SELECT
    S.concept_id,
    S.updated_at,
    S.ratings_hash,
    S.star_rating_score,
    S.star_rating_total,
    S.star_5_count,
    S.star_4_count,
    S.star_3_count,
    S.star_2_count,
    S.star_1_count
FROM `{staging_tbl}` AS S
LEFT JOIN `{ratings_tbl}` AS T
  ON T.concept_id = S.concept_id
WHERE T.concept_id IS NULL
   OR T.ratings_hash IS DISTINCT FROM S.ratings_hash
