MERGE `{ratings_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.concept_id = S.concept_id
WHEN MATCHED THEN
    UPDATE SET
        star_rating_score = S.star_rating_score,
        star_rating_total = S.star_rating_total,
        star_5_count = S.star_5_count,
        star_4_count = S.star_4_count,
        star_3_count = S.star_3_count,
        star_2_count = S.star_2_count,
        star_1_count = S.star_1_count,
        ratings_hash = S.ratings_hash,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        concept_id,
        star_rating_score,
        star_rating_total,
        star_5_count,
        star_4_count,
        star_3_count,
        star_2_count,
        star_1_count,
        ratings_hash,
        updated_at
    )
    VALUES (
        S.concept_id,
        S.star_rating_score,
        S.star_rating_total,
        S.star_5_count,
        S.star_4_count,
        S.star_3_count,
        S.star_2_count,
        S.star_1_count,
        S.ratings_hash,
        S.updated_at
    )
