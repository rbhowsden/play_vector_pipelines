MERGE `{ratings_tbl}` AS T
USING `{staging_tbl}` AS S
ON T.appid = S.appid
WHEN MATCHED THEN
    UPDATE SET
        counts_all_purchases = S.counts_all_purchases,
        review_count = S.review_count,
        review_pct = S.review_pct,
        review_score = S.review_score,
        review_score_label = S.review_score_label,
        english_review_count = S.english_review_count,
        english_review_pct = S.english_review_pct,
        english_review_score = S.english_review_score,
        english_review_score_label = S.english_review_score_label,
        updated_at = S.updated_at
WHEN NOT MATCHED THEN
    INSERT (
        appid,
        counts_all_purchases,
        review_count,
        review_pct,
        review_score,
        review_score_label,
        english_review_count,
        english_review_pct,
        english_review_score,
        english_review_score_label,
        updated_at
    )
    VALUES (
        S.appid,
        S.counts_all_purchases,
        S.review_count,
        S.review_pct,
        S.review_score,
        S.review_score_label,
        S.english_review_count,
        S.english_review_pct,
        S.english_review_score,
        S.english_review_score_label,
        S.updated_at
    )
