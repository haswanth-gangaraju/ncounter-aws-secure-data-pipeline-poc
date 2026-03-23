"""
AWS Glue ETL Job: Raw S3 → Curated S3
--------------------------------------
Ingests raw CSV/JSON/Parquet data from the raw S3 zone, validates schema,
enforces data types, and writes clean Parquet output to the curated zone.

Deployed via Terraform. Orchestrated by Step Functions.
"""

import sys
import logging
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, DoubleType

# --- Job parameters ---
args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "raw_bucket",
    "curated_bucket",
    "source_prefix",
    "target_prefix",
    "database_name",
    "table_name",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

RAW_PATH = f"s3://{args['raw_bucket']}/{args['source_prefix']}/"
CURATED_PATH = f"s3://{args['curated_bucket']}/{args['target_prefix']}/"


def read_raw_data(glue_context, database, table_name, raw_path):
    """Read raw data from S3 via Glue Data Catalog with job bookmark enabled."""
    try:
        dynamic_frame = glue_context.create_dynamic_frame.from_catalog(
            database=database,
            table_name=table_name,
            transformation_ctx="datasource",
            additional_options={"jobBookmarkKeys": ["ingestion_date"], "jobBookmarkKeysSortOrder": "asc"},
        )
        logger.info(f"Read {dynamic_frame.count()} records from {raw_path}")
        return dynamic_frame
    except Exception as e:
        logger.error(f"Failed to read raw data: {e}")
        raise


def validate_schema(df):
    """Validate required fields are present and non-null."""
    required_fields = ["record_id", "source_system", "ingestion_timestamp", "payload"]
    missing = [f for f in required_fields if f not in df.columns]
    if missing:
        raise ValueError(f"Schema validation failed. Missing fields: {missing}")

    null_counts = df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in required_fields]).collect()[0]
    for field in required_fields:
        if null_counts[field] > 0:
            logger.warning(f"Field '{field}' has {null_counts[field]} null values — filtering out")

    return df.filter(F.col("record_id").isNotNull() & F.col("ingestion_timestamp").isNotNull())


def apply_transformations(df):
    """Apply standardised transformations: type casting, deduplication, audit columns."""
    transformed = (
        df
        .withColumn("record_id", F.col("record_id").cast(StringType()))
        .withColumn("ingestion_timestamp", F.to_timestamp(F.col("ingestion_timestamp")))
        .withColumn("processing_date", F.current_date())
        .withColumn("processing_timestamp", F.current_timestamp())
        .withColumn("source_system", F.upper(F.trim(F.col("source_system"))))
        .dropDuplicates(["record_id"])
    )
    logger.info(f"Transformed {transformed.count()} records after deduplication")
    return transformed


def write_curated_parquet(glue_context, df, curated_path):
    """Write to curated zone as partitioned Parquet with Snappy compression."""
    dynamic_frame = DynamicFrame.fromDF(df, glue_context, "curated_output")

    glue_context.write_dynamic_frame.from_options(
        frame=dynamic_frame,
        connection_type="s3",
        connection_options={
            "path": curated_path,
            "partitionKeys": ["processing_date", "source_system"],
        },
        format="parquet",
        format_options={"compression": "snappy"},
        transformation_ctx="datasink",
    )
    logger.info(f"Written {dynamic_frame.count()} records to {curated_path}")


def main():
    logger.info(f"Starting ingestion job: {args['JOB_NAME']}")
    logger.info(f"Source: {RAW_PATH}")
    logger.info(f"Target: {CURATED_PATH}")

    raw_frame = read_raw_data(glueContext, args["database_name"], args["table_name"], RAW_PATH)

    if raw_frame.count() == 0:
        logger.info("No new records to process (job bookmark: already up to date)")
        job.commit()
        return

    df = raw_frame.toDF()
    df = validate_schema(df)
    df = apply_transformations(df)
    write_curated_parquet(glueContext, df, CURATED_PATH)

    logger.info(f"Job completed successfully: {args['JOB_NAME']}")
    job.commit()


if __name__ == "__main__":
    main()
