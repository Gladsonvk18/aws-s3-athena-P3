-- 1. Total cleaned rows
SELECT COUNT(*) AS processed_rows
FROM gladson_pipeline_3_glue_db.gladson_pipeline_3_processed_table;

-- 2. Inspect cleaned sample rows
SELECT *
FROM gladson_pipeline_3_glue_db.gladson_pipeline_3_processed_table
LIMIT 20;

-- 3. Confirm zero 'unknown' categories or age outliers remain (expect 0)
SELECT COUNT(*) AS invalid_rows
FROM gladson_pipeline_3_glue_db.gladson_pipeline_3_processed_table
WHERE job = 'unknown' OR education = 'unknown' OR age < 18 OR age > 100;
