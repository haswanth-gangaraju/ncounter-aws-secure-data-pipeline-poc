"""
AWS Glue ETL Job: Refined S3 → Redshift
-----------------------------------------
Loads refined Parquet data from the curated S3 zone into Amazon Redshift
using COPY command for bulk ingestion. Applies UPSERT pattern via staging table.

Credentials retrieved from AWS Secrets Manager (no hardcoded secrets).
"""

import sys
import json
import boto3
import logging
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "refined_bucket",
    "refined_prefix",
    "redshift_secret_arn",
    "redshift_jdbc_url",
    "target_schema",
    "target_table",
    "iam_role_arn",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

REFINED_PATH = f"s3://{args['refined_bucket']}/{args['refined_prefix']}/"
STAGING_TABLE = f"{args['target_schema']}.stg_{args['target_table']}"
TARGET_TABLE = f"{args['target_schema']}.{args['target_table']}"


def get_redshift_credentials(secret_arn):
    """Retrieve Redshift credentials from AWS Secrets Manager."""
    client = boto3.client("secretsmanager")
    response = client.get_secret_value(SecretId=secret_arn)
    secret = json.loads(response["SecretString"])
    return secret["username"], secret["password"]


def copy_to_staging(connection, staging_table, refined_path, iam_role):
    """Bulk load refined Parquet data into Redshift staging table via COPY."""
    truncate_sql = f"TRUNCATE TABLE {staging_table};"
    copy_sql = f"""
        COPY {staging_table}
        FROM '{refined_path}'
        IAM_ROLE '{iam_role}'
        FORMAT AS PARQUET
        SERIALIZETOJSON;
    """
    with connection.cursor() as cursor:
        cursor.execute(truncate_sql)
        cursor.execute(copy_sql)
        connection.commit()
        logger.info(f"COPY into {staging_table} completed from {refined_path}")


def upsert_to_target(connection, staging_table, target_table, join_key="record_id"):
    """UPSERT from staging into target table using DELETE + INSERT pattern."""
    delete_sql = f"""
        DELETE FROM {target_table}
        USING {staging_table}
        WHERE {target_table}.{join_key} = {staging_table}.{join_key};
    """
    insert_sql = f"""
        INSERT INTO {target_table}
        SELECT * FROM {staging_table};
    """
    with connection.cursor() as cursor:
        cursor.execute(delete_sql)
        cursor.execute(insert_sql)
        connection.commit()
        logger.info(f"UPSERT into {target_table} completed")


def get_record_count(connection, table):
    """Return current row count for a Redshift table."""
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM {table};")
        return cursor.fetchone()[0]


def main():
    import psycopg2

    logger.info(f"Starting Redshift load job: {args['JOB_NAME']}")

    username, password = get_redshift_credentials(args["redshift_secret_arn"])

    # Parse JDBC URL for psycopg2 connection
    # jdbc:redshift://<host>:<port>/<database>
    jdbc = args["redshift_jdbc_url"].replace("jdbc:redshift://", "")
    host_port, database = jdbc.rsplit("/", 1)
    host, port = host_port.rsplit(":", 1)

    conn = psycopg2.connect(
        host=host,
        port=int(port),
        database=database,
        user=username,
        password=password,
        sslmode="require",
    )

    try:
        copy_to_staging(conn, STAGING_TABLE, REFINED_PATH, args["iam_role_arn"])
        upsert_to_target(conn, STAGING_TABLE, TARGET_TABLE)
        count = get_record_count(conn, TARGET_TABLE)
        logger.info(f"Load complete. {TARGET_TABLE} now contains {count} rows.")
    finally:
        conn.close()

    job.commit()


if __name__ == "__main__":
    main()
