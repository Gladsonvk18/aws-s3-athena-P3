import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col, trim, lower, regexp_replace, expr

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. Read raw CSV directly as strings (bypasses Glue Catalog int-parsing crash on "")
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .csv("s3://gladson-practice-pipeline-3/raw/")
)

print(f"Initial raw row count: {df.count()}")

# 2. Drop irrelevant campaign columns
df = df.drop(
    'contact', 'day_of_week', 'month', 'duration', 'pdays',
    'previous', 'poutcome', 'y', 'campaign', 'day'
)

# 3. Drop completely empty rows
df = df.dropna(how="all")

# 4. Standardize strings
for c in ['job', 'marital', 'education', 'default', 'housing', 'loan']:
    df = df.withColumn(c, lower(trim(col(c))))

df = df.withColumn("job", regexp_replace(col("job"), r"\.$", ""))

# 5. Safely cast numeric columns using try_cast
df = df.withColumn("age", expr("try_cast(trim(age) AS INT)"))
df = df.withColumn("balance", expr("try_cast(trim(balance) AS INT)"))

df = df.dropna(subset=["age", "job", "marital", "education"])
df = df.fillna({"balance": 0, "default": "no", "housing": "no", "loan": "no"})

# 6. Filter out 'unknown' values and invalid age outliers
df = df.filter((col("education") != "unknown") & (col("job") != "unknown"))
df = df.filter((col("age") >= 18) & (col("age") <= 100))

# 7. Remove duplicate rows
df = df.dropDuplicates()

print(f"Final cleaned row count: {df.count()}")
df.show(20, truncate=False)

# 8. Write Snappy Parquet and register processed table in Glue Catalog
dynamic_frame = DynamicFrame.fromDF(df, glueContext, "dynamic_frame")

s3_output_path = "s3://gladson-practice-pipeline-3/processed/"

s3_sink = glueContext.getSink(
    path=s3_output_path,
    connection_type="s3",
    updateBehavior="UPDATE_IN_DATABASE",
    partitionKeys=[],
    compression="SNAPPY",
    enableUpdateCatalog=True,
    transformation_ctx="s3_sink"
)

s3_sink.setCatalogInfo(
    catalogDatabase="gladson_pipeline_3_glue_db",
    catalogTableName="gladson_pipeline_3_processed_table"
)

s3_sink.setFormat("glueparquet")
s3_sink.writeFrame(dynamic_frame)

job.commit()
