# AWS Glue ETL Pipeline 3 (`gladson-pipeline-3-glue-job`)

Serverless ETL pipeline built on **AWS Glue 5.0 (Apache Spark 3.5)** that ingests raw banking CSV data from Amazon S3, applies schema casting, string normalization, outlier filtering, and deduplication, and writes Snappy-compressed Parquet tables to the AWS Glue Data Catalog for querying via Amazon Athena.

## Architecture
- **Source:** `s3://gladson-practice-pipeline-3/raw/` (CSV)
- **Transformations (PySpark):**
  - Dropped unused campaign columns (`contact`, `day_of_week`, `month`, `duration`, `pdays`, `previous`, `poutcome`, `y`, `campaign`, `day`)
  - Normalized categorical text (`lower`, `trim`, trailing period cleanup on `job`)
  - Safe integer casting via `try_cast` on `age` and `balance`
  - Filtered out `'unknown'` categories and age outliers (`18 <= age <= 100`)
  - Deduplicated records across partitions via `dropDuplicates()`
- **Sink:** `s3://gladson-practice-pipeline-3/processed/` (Snappy Parquet)
- **Catalog & Query:** `gladson_pipeline_3_glue_db.gladson_pipeline_3_processed_table` via Amazon Athena
